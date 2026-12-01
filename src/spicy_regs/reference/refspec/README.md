# RefSpec vendored bytes: agency projection, agency registry view, U.S. Code oracle and act sections

These files are RefSpec's and must never be edited in place. A new RefSpec
release is a new copy, with new digests pinned in `spicy_regs/ontology/agencies.py`.
The loader there reads the tables and refuses any bytes whose sha256 is not the
pinned one.

Bytes are pinned; logical digests are compared. A RefSpec lock change (a new
pyarrow, say) can move a file's bytes without changing its rows. Such a copy is
re-vendored with new byte pins only after its logical digest is shown equal to
the one recorded here. A changed logical digest is a new release, which needs
its own review.

## Agency Registry View 1.5 (`agency-registry-view/`)

Copied byte for byte from RefSpec `0.1.0.dev31` (`Formspec-Labs/RefSpec@db4d41a7`),
release `agency-registry-2026-09-26` with the four owner-approved succession events
from `plans/agency-succession-four/candidates.json` admitted (14 events / 20 result rows).
View 1.5 adds 29 reviewed identity bridges and 19 recorded non-emissions to View 1.4.
Bridges link Federal Register (FR) organizations to reviewed counterparts in the
Electronic Code of Federal Regulations (eCFR), Federal Hierarchy, or Office of
Personnel Management (OPM) rosters. RefSpec built the tables with PyArrow 25.0.1.

| File | Bytes | Rows | SHA-256 |
| --- | ---: | ---: | --- |
| `view-manifest.json` | 4,690 | — | `c28d02f4532dfdd6baaa88e428f9c617e12d4812c885ce0449c56d43cb600945` |
| `tables/agency-registry-bridges.parquet` | 13,404 | 42 | `969a27f212ca4c4fa8fee77c2c3925d6bd921a7387f39bce86af31ae66266ca0` |
| `tables/agency-registry-events.parquet` | 23,927 | 20 | `6e57c4ff49844dea59dad192d86b5a26d542ba708c562ec0a83b50d60956b6c9` |
| `tables/agency-registry-non-emissions.parquet` | 11,963 | 30 | `48e4464a4a417f19ce0879a5e5b77edacb4b29fda906d00d2ab4f1784ff92164` |
| `tables/agency-registry-current-successors.parquet` | 1,153 | 20 | `c9858b63e463b174bdc3838a5d0fa25a7321a74e773ce9fbb3097f51d81fd9dd` |
| `tables/agency-registry-aliases.parquet` | 50,011 | 157 | `74bba3bdccaf3e2b6111b8320d695f74c777d3a405de73e04a0475c28df834a9` |
| `tables/agency-registry-organizations.parquet` | 21,914 | 472 | `9c8ad56c3a565b08f9b7177d8463c4f6d4807d4160610c695766d00a24a3e891` |
| `tables/agency-projection.parquet` | 66,304 | 321 | `9b0296b69a8d009199607929841fe8dc9a20f528319988e8d70eaaeab88c5303` |
| `tables/agency-projection-unresolved.parquet` | 6,631 | 10 | `7aa01a441ba254575aac427d72f0c593ace5a1f3d177b6bc8f927c1967a43ca6` |

Provenance from `view-manifest.json`:

- View ID: `urn:ref:agency-registry-view:8ca8116d0ac7eedff9e6c939dc63731ba3df8e6f782c83e6d392f7c0446061c1`
- Logical digest: `sha256:48bbe1085a33b68d4bb8bde7db1a0238b896079af9f14e27d4cec02a90648c05`
- Canonical payload digest: `sha256:6ec3f8864d7ae95e3ef9545d41db078485ae795b90215aad93b18110d9eb5188`
- Source release: `sha256:92526577c6a5465d3bf3f2c2838d5b81fa4a9572cecf13f1af369ca69f2f8e9f`
- Federal Register roster: `sha256:0ab874f045462fa665b9a2ef48aa34f373570dc710bcc8fb1b63db0ad8c7b5e6`
- REF-038 mapping: `sha256:0dd32dd5320a0d1553f10818a7a31e95e2c3b9b6567df224dd359a8038e14db4`
- Decision record: `docs/decisions.md#ref-072`; name key version: `1`.
- Reviewed candidate inputs:
  - `plans/agency-registry-alias-batch-2-candidates.json`: `sha256:0cb4bfbf239d4b2f8bb555f944484b4c47ad18d9df1dd6a1d505ff442953766d`
  - `plans/agency-registry-alias-batch-candidates.json`: `sha256:f27a8b66b414ed8c75153340997623b589c5fe1820d75e60ec73953d361c0b82`
  - `plans/agency-registry-batch-1-candidates.json`: `sha256:7fe88a9167a9363f5c2bfdcd3911953b7323abe1564d40586991c9612f95f4bc`
  - `plans/agency-registry-batch-2-candidates.json`: `sha256:8be768e3ee4a11f288e168cc037bc04f01dc8311429727be329e0ef270fd778a`
  - `plans/agency-succession-four/candidates.json`: `sha256:d20e366581fb9739b5a364cc57b847987535b8f9cf369620169c6fd18d5fa281`

`lookup_agency` reports the view and all eight table digests in
`registry_evidence.publication`. Name lookups match reviewed aliases and roster
names exactly after applying RefSpec's published name key. With `as_of`, the
reply follows dated succession events on or before that date, keeps split
results separate, and lists known later transitions. An undated roster mapping
or identity bridge is not proof that an agency existed on the requested date.
The older `on_date` option still returns evidence without resolving lineage
for that date. Document-to-agency code assignment still uses current lineage.

## U.S. Code section oracle and Table III act sections (`usc-section-oracle/`, `usc-act-index/`)

Owner answers of 2026-10-31 (layer2-citations Q2 and Q4): vendor RefSpec's six digest-pinned
OLRC oracle tables and its Table III act-sections table as reference SQL tables. Each file is
served as a view of the same name (`relationship_views/reference.py`, which pins every sha256
below and refuses other bytes); `tests/test_reference_tables.py` holds the bytes, these pins and
this table equal.

Copied from RefSpec `f8857c8669a412bd6c254aa0b3a23cf05a52e04d` (origin/main, 2026-10-31), where
the bytes are tracked in git:

- the oracle, `research/evidence/usc-section-oracle-2026-08-24/` (generation 2). Its README's
  Files table and `refspec.registry.usc_section_oracle._ORACLE_PINS` state these six digests.
  Sources: OLRC release point 119-102 USLM XML and the annual historical archives 1994-2024.
  RefSpec's `_section_key` orders range bounds as (stem, rest as text), which misorders
  `698v-4`/`698v-10` and `2689s`/`2689aa`; these tables carry the bounds as printed, so a reader
  orders them itself (`identifiers.section_order_sql`).
- the act sections, `portfolio/distributions/usc-act-index-2026-08-22/` (`receipt.json`,
  `outputs`): OLRC Table III bulk member `fulldump@119-73.xml`, release point 119-73, which the
  publisher no longer serves. Its popular-names and quarantine tables are not vendored.

| View | File | Bytes | Rows | sha256 |
| --- | --- | ---: | ---: | --- |
| `usc_oracle_sections` | `usc-section-oracle/usc-oracle-sections.parquet` | 303,565 | 59,364 | `bbb450afb00cc7a28e2fcab7943d47207e8c1899f1e83209bd92d893fe39daac` |
| `usc_oracle_ranges` | `usc-section-oracle/usc-oracle-ranges.parquet` | 40,666 | 1,751 | `070226e36d324a15226bd84ce9f5e4a297b43ff83365dba37ed281d3186cd736` |
| `usc_oracle_annual_sections` | `usc-section-oracle/usc-oracle-annual-sections.parquet` | 7,594,553 | 1,572,225 | `4757327d2bbcd5258d0fc51f0658df7fc9999c21d5a40dbe0c2d466cf25e7323` |
| `usc_oracle_annual_ranges` | `usc-section-oracle/usc-oracle-annual-ranges.parquet` | 178,394 | 49,960 | `c8cd96e1d13e4f429e1024f3a9fe25b8527036eae0adfd9ad29d9656522b43a3` |
| `usc_oracle_subsections` | `usc-section-oracle/usc-oracle-subsections.parquet` | 1,100,246 | 160,209 | `d7502945223eed92bdeb65e6a73cf52240febefe9814180675fc4df512cd08ed` |
| `usc_oracle_chapters` | `usc-section-oracle/usc-oracle-chapters.parquet` | 11,668 | 2,905 | `031ae7f3435f7ba2969bdf2c94b699170a63fe3183dd289ca23fa0ce45e90cb3` |
| `usc_act_sections` | `usc-act-index/usc-act-sections.parquet` | 2,213,252 | 302,156 | `9040d4460e90704aef911b4d4f704e9f432cebd7b58717f31f090a3008ca6159` |

## CCN definition for hospital reports

`ccn-definition.json` records RefSpec's unchanged CCN definition from
`1e110da25124fa2e6dd5355500d71f49b398a603` (`src/refspec/registry/nppes_npi_identifiers.py`, module SHA-256
`86e4096408c2e2803def559c56500fd4d6fb427b0f1c43038e50653cc8ab1bd4`). The thin adapter
`ontology/ccn.py` verifies the artifact SHA-256 `143472e11b719cd424b449704a2c5c40f02330cc0a9df547abde3aba0eb48f87` before applying it.
RefSpec remains the definition owner under REF-024; this is a local reference
artifact adoption, not a RefSpec public release. The full RefSpec package pins
SpicyDocs 0.54.0, incompatible with this receiver's adopted provider. The owned
receiver environment uses Python 3.12, which satisfies RefSpec's Python bound.

The artifact records the exact Python regex, flags, full-match behavior,
`str.strip` normalization, messages and CMS authority references. Python `\d`
continues to accept Unicode decimal digits in the first two positions; the
suffix remains ASCII uppercase alphanumeric. The hospital consumer still
requires six characters and rejects normalized values that differ from native
input. Tests retain the old function as an independent oracle, with no declared
verdict divergences. Retained provider IDs and mutation evidence are recorded
in the final package handoff.

## U.S. Code disposition tables (`usc-disposition-tables/`, `ss-iorw`)

Vendored from RefSpec (`fork/main` `facc0eb5`, `research/evidence/usc-disposition-tables-2026-08-23/`,
`usc-disposition-tables-2026-11-18/`, and `usc-disposition-tables-2026-11-18-complete/`). All 9 tables across 8
recodification families (Titles 10 ROPMA, 31, 34 [editorial reclassification], 41, 46 / 46 App., 49 / 49 App., 49
positive-law companion, 51, and 54) are SHA-256-pinned and verified at load time by
`spicy_regs.ontology.usc_dispositions`.

| File | Bytes | Rows | sha256 |
| --- | ---: | ---: | --- |
| `usc-disposition-tables/usc-1996-title10-ropma-disposition.parquet` | 9,180 | 371 | `5a08734b3c8ea948340203e0e3c67a256a6a62c95ece863a1328a662691eace6` |
| `usc-disposition-tables/usc-1994-title31-disposition.parquet` | 21,251 | 1,563 | `febacca0f59193fc4524ce780d29ba5440d8ee47f8041f133fda161d0c765cd5` |
| `usc-disposition-tables/usc-2017-title34-disposition.parquet` | 21,329 | 1,002 | `17e063ddd410d39c135e4d14550dceadc62707a811dc9e7bd2f63999014dd047` |
| `usc-disposition-tables/usc-2011-title41-disposition.parquet` | 9,706 | 549 | `327de9b607eaf74679c21af8a6cf27086c7bf5aaf19c01dbcf3005959fa3a51b` |
| `usc-disposition-tables/usc-2006-title46-disposition.parquet` | 29,320 | 2,169 | `2b6a315482a8b8ba142360ea3303e55e6e8e07d632ebe4c3a1a24d38a9efca84` |
| `usc-disposition-tables/usc-1994-title49-disposition.parquet` | 37,672 | 3,102 | `8403212c0193b3361accf7ff4be238420634beb5aa5740d78b9960fef5b2aedd` |
| `usc-disposition-tables/usc-1994-title49-positivelaw-disposition.parquet` | 4,624 | 49 | `6387ca0487ec234ae04811e90d1490e9bf93407d1b3dd5f3fa40836e3bc21510` |
| `usc-disposition-tables/usc-2010-title51-disposition.parquet` | 8,074 | 345 | `507bdd8da5dd9a1ff6b5f395193408e1f36120803637ee367ddfecc3792d7c0a` |
| `usc-disposition-tables/usc-2014-title54-disposition.parquet` | 17,061 | 626 | `49e79253f9240b75edd85afa3d8fe9b513e231e060434d4fea0d6bab3ac60034` |

## Act index popular names, quarantine, and source credits (`usc-act-index/`, `ss-njjd`)

Vendored from RefSpec (`fork/main` `facc0eb5`, `output/usc-act-index-2026-08-22/` and
`output/usc-source-credit-index-2026-08-02/`), complementing the already-vendored `usc-act-sections.parquet`
(`9040d4460e90704aef911b4d4f704e9f432cebd7b58717f31f090a3008ca6159`). All four files are SHA-256-pinned and
verified at load time by `spicy_regs.ontology.act_resolution`.

| File | Bytes | Rows | sha256 |
| --- | ---: | ---: | --- |
| `usc-act-index/usc-popular-names.parquet` | 563,299 | 20,865 | `603d5b072133d8fe6802736aeaa70b9fb9832e4fb996158a083fae3ce1026a9a` |
| `usc-act-index/usc-act-sections.parquet` | 2,213,252 | 302,156 | `9040d4460e90704aef911b4d4f704e9f432cebd7b58717f31f090a3008ca6159` |
| `usc-act-index/quarantine.parquet` | 369,783 | 35,805 | `a89305172a27e682488e05e8fc82d8b0521d20a8fcee7d97a00331e8527acfac` |
| `usc-act-index/usc-source-credits.parquet` | 60,840 | 3,721 | `d377545fe60d592a120bda30dffba665380cf82f826ae06cb327a581f0af9d8a` |
