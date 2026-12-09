"""Transform: build ``lobbying_committee_links.parquet``, the lobbying organization ↔ FEC committee sponsor bridge.

The lobbying disclosure tables (Senate LDA ``registrant_id`` / ``client_id``) and the FEC tables (``committee_id``)
share no identifier, so the only link between a lobbying organization and a PAC is a name. This table makes one
deliberately narrow link, once: an organization named on an LDA filing, as client or registrant, whose name is the
connected organization an FEC committee states as its sponsor in ``fec_committee_history``.

**Grain.** One row per (``organization`` string as filed on ``lobbying_filings``, ``committee_id``). The string is
kept as filed, so it joins straight back to ``lobbying_filings.client_name`` or ``registrant_name``; two spellings of
one organization are two rows.

**Match rule: the stated sponsor, exactly.** Both names are read by the same normalization as
``org_committee_links`` (uppercase, parenthetical asides and apostrophes dropped, ``&`` → ``AND``, punctuation →
space), with trailing legal suffixes (``INC``, ``LLC``, ``CORPORATION``, ...) and a leading ``THE`` removed; the two
results must be equal. Nothing looser: no PAC-name tier, no prefix tier, no subsidiary or ``SERVICES`` stripping, so
``AMAZON.COM SERVICES LLC`` does not reach the PAC sponsored by ``AMAZON.COM, INC.``. A committee whose own name
resembles the organization but that states no sponsor is not linked. ``match_method`` is
:data:`MATCH_METHOD_SPONSOR` on every row, so a looser method can arrive later as extra rows.

**The FEC side.** Every sponsor a committee stated across its history cycles is read; FEC's placeholders (``NONE``,
``N/A``, ...) state none, by spicy-docs' ``is_placeholder_name``. ``first_sponsor_cycle`` / ``last_sponsor_cycle``
bound the cycles whose statement matches, ``connected_organization_name`` is the latest matching statement verbatim,
and ``latest_sponsor_matches`` says whether the committee's most recent statement still names this organization.
As in ``org_committee_links``, a candidate's committee (type H, S or P) or a leadership PAC (designation D) counts in
the fan-out but is left out of the table.

**Lobbyist/registrant PACs.** ``lobbyist_registrant_pac`` is the status on the committee's newest Form 1 in FEC's
lobbyist/registrant committees file (``fec_lobbyist_registrations``): ``yes``, ``no``, or NULL for a committee the
file never lists. FEC describes the status as yes or no; the file carries ``Y`` or a blank, and a blank is read as
no. Form 1s filed the same day are ordered by FEC image number.

**Fan-out.** ``committee_match_count`` is the number of committees the organization's name matched, so an affiliate
network (one federation, many locals' PACs) is visible on every row rather than truncated.

``lobbying_filings.parquet`` and ``fec_lobbyist_registrations.parquet`` are read from ``output_dir`` when present,
otherwise from the public bucket over ``httpfs``, so Parquet projection fetches only the columns named here.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.duckdb_settings import load_public_http
from spicy_regs.parquet_layout import write_query
from spicy_regs.public_url import published_table_source
from spicy_regs.transforms.build_org_committee_links import (
    CANDIDATE_COMMITTEE_TYPES,
    GENERIC_ORG_CORES,
    LEADERSHIP_PAC_DESIGNATION,
    _core,
    _normalize,
    _sql_str,
)

OUTPUT = "lobbying_committee_links.parquet"
FILINGS = "lobbying_filings.parquet"
LOBBYIST_REGISTRATIONS = "fec_lobbyist_registrations.parquet"

# The published schema, in a fixed order.
COLUMNS: tuple[tuple[str, str], ...] = (
    ("organization", "VARCHAR"),
    ("organization_core", "VARCHAR"),
    ("as_client", "BOOLEAN"),
    ("as_registrant", "BOOLEAN"),
    ("client_filing_count", "BIGINT"),
    ("registrant_filing_count", "BIGINT"),
    ("first_filing_year", "INTEGER"),
    ("last_filing_year", "INTEGER"),
    ("committee_id", "VARCHAR"),
    ("committee_name", "VARCHAR"),
    ("committee_type_full", "VARCHAR"),
    ("designation_full", "VARCHAR"),
    ("organization_type_full", "VARCHAR"),
    ("committee_state", "VARCHAR"),
    ("connected_organization_name", "VARCHAR"),
    ("first_sponsor_cycle", "INTEGER"),
    ("last_sponsor_cycle", "INTEGER"),
    ("latest_sponsor_matches", "BOOLEAN"),
    ("match_method", "VARCHAR"),
    ("committee_match_count", "BIGINT"),
    ("lobbyist_registrant_pac", "VARCHAR"),
    ("lobbyist_registrant_pac_filed_date", "DATE"),
)

# The one match rule: the organization's name equals the sponsor the committee states, after normalization.
MATCH_METHOD_SPONSOR = "sponsor_exact"

# A core shorter than this is not a name ("A", a lone digit); two characters keeps short real ones ("3M").
MIN_CORE_LENGTH = 2


def build_query(filings_source: str, committees_file: str, history_file: str, lobbyists_source: str) -> str:
    """Return the ordered rows for the link table.

    Split out from :func:`build_lobbying_committee_links` so the exact published SQL can be inspected without a
    DuckDB connection or R2 access.
    """
    filings_source = filings_source.replace("'", "''")
    committees_file = committees_file.replace("'", "''")
    history_file = history_file.replace("'", "''")
    lobbyists_source = lobbyists_source.replace("'", "''")

    org_core = _core(_normalize("r.organization"), decorations=False)
    sponsor_core = _core(_normalize("h.connected_organization_name"), decorations=False)
    blocklist = ", ".join(_sql_str(entry) for entry in sorted(GENERIC_ORG_CORES))
    never_own_types = ", ".join(_sql_str(code) for code in CANDIDATE_COMMITTEE_TYPES)

    return f"""
        WITH filings AS (
            SELECT client_name, registrant_name, TRY_CAST(filing_year AS INTEGER) AS filing_year
            FROM read_parquet('{filings_source}')
        ),
        -- Each filing names its client and its registrant; both are lobbying organizations.
        roles AS (
            SELECT client_name AS organization, 1 AS is_client, 0 AS is_registrant, filing_year
            FROM filings WHERE client_name IS NOT NULL AND trim(client_name) <> ''
            UNION ALL
            SELECT registrant_name, 0, 1, filing_year
            FROM filings WHERE registrant_name IS NOT NULL AND trim(registrant_name) <> ''
        ),
        orgs_rolled AS (
            SELECT
                organization,
                sum(is_client)::BIGINT AS client_filing_count,
                sum(is_registrant)::BIGINT AS registrant_filing_count,
                min(filing_year) AS first_filing_year,
                max(filing_year) AS last_filing_year
            FROM roles
            GROUP BY organization
        ),
        orgs AS (
            SELECT r.*, {org_core} AS organization_core
            FROM orgs_rolled r
            WHERE NOT is_placeholder_name(r.organization)
        ),
        orgs_eligible AS (
            SELECT * FROM orgs
            WHERE length(organization_core) >= {MIN_CORE_LENGTH}
              AND organization_core NOT IN ({blocklist})
        ),
        -- Every sponsor each committee stated, one per history cycle; a placeholder states none.
        statements AS (
            SELECT
                h.committee_id,
                TRY_CAST(h.cycle AS INTEGER) AS cycle,
                h.connected_organization_name,
                {sponsor_core} AS sponsor_core
            FROM read_parquet('{history_file}') h
            WHERE h.committee_id IS NOT NULL
              AND h.connected_organization_name IS NOT NULL
              AND NOT is_placeholder_name(h.connected_organization_name)
        ),
        -- The sponsor each committee stated most recently.
        latest_statement AS (
            SELECT committee_id, sponsor_core AS latest_core
            FROM statements
            QUALIFY ROW_NUMBER() OVER (PARTITION BY committee_id ORDER BY cycle DESC NULLS LAST) = 1
        ),
        matched AS (
            SELECT
                o.organization,
                s.committee_id,
                min(s.cycle) AS first_sponsor_cycle,
                max(s.cycle) AS last_sponsor_cycle,
                arg_max(s.connected_organization_name, s.cycle) AS connected_organization_name
            FROM orgs_eligible o
            JOIN statements s ON o.organization_core = s.sponsor_core
            GROUP BY o.organization, s.committee_id
        ),
        committees AS (
            SELECT
                f.committee_id,
                f.name AS committee_name,
                f.committee_type_full,
                f.designation_full,
                f.organization_type_full,
                f.state AS committee_state,
                -- A candidate's committee or a leadership PAC is never an organization's own committee; it still
                -- counts in the fan-out below.
                coalesce(f.committee_type, '') NOT IN ({never_own_types})
                    AND coalesce(f.designation, '') <> {_sql_str(LEADERSHIP_PAC_DESIGNATION)} AS can_be_own
            FROM read_parquet('{committees_file}') f
            WHERE f.committee_id IS NOT NULL
        ),
        counted AS (
            SELECT m.*, c.* EXCLUDE (committee_id),
                   count(*) OVER (PARTITION BY m.organization)::BIGINT AS committee_match_count
            FROM matched m
            JOIN committees c ON c.committee_id = m.committee_id
        ),
        -- The newest Form 1 in FEC's lobbyist/registrant committees file; same-day filings by image number.
        lobbyist AS (
            SELECT
                committee_id,
                CASE WHEN coalesce(is_lobbyist, false) THEN 'yes' ELSE 'no' END AS status,
                filed_date
            FROM read_parquet('{lobbyists_source}')
            WHERE committee_id IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY committee_id
                ORDER BY filed_date DESC NULLS LAST,
                         TRY_CAST(regexp_extract(image_url, '_([0-9]+)', 1) AS HUGEINT) DESC NULLS LAST
            ) = 1
        )
        -- Every column is cast explicitly so the published schema is pinned by this query.
        SELECT
            o.organization::VARCHAR AS organization,
            o.organization_core::VARCHAR AS organization_core,
            (o.client_filing_count > 0)::BOOLEAN AS as_client,
            (o.registrant_filing_count > 0)::BOOLEAN AS as_registrant,
            o.client_filing_count::BIGINT AS client_filing_count,
            o.registrant_filing_count::BIGINT AS registrant_filing_count,
            o.first_filing_year::INTEGER AS first_filing_year,
            o.last_filing_year::INTEGER AS last_filing_year,
            m.committee_id::VARCHAR AS committee_id,
            m.committee_name::VARCHAR AS committee_name,
            m.committee_type_full::VARCHAR AS committee_type_full,
            m.designation_full::VARCHAR AS designation_full,
            m.organization_type_full::VARCHAR AS organization_type_full,
            m.committee_state::VARCHAR AS committee_state,
            m.connected_organization_name::VARCHAR AS connected_organization_name,
            m.first_sponsor_cycle::INTEGER AS first_sponsor_cycle,
            m.last_sponsor_cycle::INTEGER AS last_sponsor_cycle,
            (l.latest_core = o.organization_core)::BOOLEAN AS latest_sponsor_matches,
            {_sql_str(MATCH_METHOD_SPONSOR)}::VARCHAR AS match_method,
            m.committee_match_count::BIGINT AS committee_match_count,
            p.status::VARCHAR AS lobbyist_registrant_pac,
            p.filed_date::DATE AS lobbyist_registrant_pac_filed_date
        FROM counted m
        JOIN orgs_eligible o ON o.organization = m.organization
        LEFT JOIN latest_statement l ON l.committee_id = m.committee_id
        LEFT JOIN lobbyist p ON p.committee_id = m.committee_id
        WHERE m.can_be_own
        -- Sorted by organization so `WHERE organization = ?` prunes row groups.
        ORDER BY o.organization, m.committee_id
    """


def build_lobbying_committee_links(output_dir: Path, *, remote: Mapping[str, str] | None = None) -> Path:
    """Build ``lobbying_committee_links.parquet`` (lobbying organization → FEC committee it sponsors).

    ``remote`` maps an input key to the URL to read it from instead of resolving it, as :func:`main` passes them.
    """
    import duckdb
    import duckdb.func
    from spicy_docs.schemas.fec_committee_history import is_placeholder_name  # imported on use: spicy-docs is optional

    committees_file, history_file = output_dir / "fec_committees.parquet", output_dir / "fec_committee_history.parquet"
    for required in (committees_file, history_file):
        if not required.exists():
            raise FileNotFoundError(f"{required.name} not found in {output_dir}")

    remote = remote or {}
    filings = remote.get(FILINGS) or published_table_source(output_dir, FILINGS)
    lobbyists = remote.get(LOBBYIST_REGISTRATIONS) or published_table_source(output_dir, LOBBYIST_REGISTRATIONS)
    out_file = output_dir / OUTPUT

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)

    def placeholder_batch(names: pa.Array) -> pa.Array:
        """Apply spicy-docs' predicate to one Arrow batch of names."""
        return pa.array([is_placeholder_name(name) for name in names.to_pylist()], type=pa.bool_())

    con = duckdb.connect()
    # FEC's placeholders are read by spicy-docs' predicate under its own name, on both sides of the match. It is
    # registered per Arrow batch: called once per row from DuckDB's worker threads it ran for over 20 minutes on the
    # ~100K filed names (2026-12-08), against seconds per batch.
    con.create_function(
        "is_placeholder_name",
        placeholder_batch,
        ["VARCHAR"],
        "BOOLEAN",
        type=duckdb.func.PythonUDFType.ARROW,
        null_handling=duckdb.func.FunctionNullHandling.SPECIAL,
    )
    con.execute("SET memory_limit='4GB'")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{spill_dir}'")
    if filings.startswith("https://") or lobbyists.startswith("https://"):
        load_public_http(con)

    logger.info("Building lobbying organization ↔ committee links via DuckDB...")
    query = build_query(filings, str(committees_file), str(history_file), lobbyists)
    write_query(con.execute(query), out_file, row_group_size=50_000)
    con.close()

    rows = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("lobbying_committee_links: {:,} rows", rows)
    return out_file


#: The published FEC tables the build reads as local files; the lobbying tables stay remote (projection pushdown).
FEC_INPUTS = ("fec_committees.parquet", "fec_committee_history.parquet")
#: Where :func:`main` records what it read.
SOURCES_RECORD = "sources.json"


def fetch_inputs(work: Path, base_url: str | None = None) -> dict[str, dict]:
    """Download the published FEC inputs into ``work`` and describe every input the build will read.

    Each entry names the published file's URL and its pin (``sha256``, ``rows``) from the current publication index.
    The two FEC tables are downloaded and checked against their pins; the lobbying tables are read remotely.
    """
    from spicy_regs.cli import DEFAULT_HEADERS
    from spicy_regs.public_url import resolve_r2_base_url
    from spicy_regs.sources import publication

    base_url = resolve_r2_base_url(base_url or os.environ.get("R2_PUBLIC_URL"))
    index = publication.current_index(base_url)
    described = {}
    for key in (*FEC_INPUTS, FILINGS, LOBBYIST_REGISTRATIONS):
        member = publication.single_member(index, key, base_url=base_url)
        if key in FEC_INPUTS:
            publication.fetch_member(base_url, member, work / key, member.path, headers=DEFAULT_HEADERS, timeout=60.0)
        described[key] = {"url": f"{base_url}/{member.path}", "sha256": member.sha256, "rows": member.rows}
    return described


def main(argv: list[str] | None = None, *, fetch=fetch_inputs) -> int:
    """Build the table from the current published inputs into ``--out``, with a record of what was read.

    ``--out`` receives ``lobbying_committee_links.parquet`` and ``sources.json`` (``built_at`` and each input's URL
    and pin), each written only once the build has finished. Nothing is published.
    """
    import argparse
    from datetime import datetime, timezone
    from tempfile import TemporaryDirectory

    parser = argparse.ArgumentParser(
        prog="python -m spicy_regs.transforms.build_lobbying_committee_links", description=main.__doc__
    )
    parser.add_argument("--out", type=Path, required=True, help="directory to write the table and sources.json into")
    parser.add_argument("--base-url", help="public data host to read (default: the configured one)")
    args = parser.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".lobbying-committee-links-", dir=args.out) as scratch:
        work = Path(scratch)
        inputs = fetch(work, args.base_url)
        remote = {key: inputs[key]["url"] for key in (FILINGS, LOBBYIST_REGISTRATIONS) if key in inputs}
        built = build_lobbying_committee_links(work, remote=remote)
        record = {
            "built_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "rows": pq.ParquetFile(built).metadata.num_rows,
            "inputs": inputs,
        }
        (work / SOURCES_RECORD).write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        os.replace(built, args.out / OUTPUT)
        os.replace(work / SOURCES_RECORD, args.out / SOURCES_RECORD)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
