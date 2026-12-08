"""Digest-verified read-only client and public lookup pack exporter for SpicyEntities.

Consumes any compiled ``urn:spicyentities:catalog`` DDK catalog directory (with
strict ``catalog.lock.json`` SHA-256 and output-set integrity verification,
including automatic sibling lookup across ``.*.generations/`` stores when an
explicit ``expected_lock_sha256`` pin is requested).

Provides:
- Fast DuckDB-backed entity resolution by ``(source_system, source_identifier)``
  or opaque ``entity_id`` (``person:...`` / ``org:...``), including succession
  walks (``current_successor_entity_ids``) and honest visibility reporting
  (``publishable`` default; ``internal_evidence_only`` never leaked to public
  callers).
- Full entity dossiers combining canonical attributes, cross-system identifiers
  with RefSpec resolver URLs and multiplicity metadata, historical labels,
  non-retracted judgements, lifecycle events, standing relationships, witness
  appearance decisions (replacing frozen ``person_identity_decisions`` per
  REF-085), and cross-stack navigation hints for SpicyGov and Congressional Tech.
- DuckDB view registration (``register_duckdb_views``) so SQL queries in
  SpicyRegs MCP or analytics notebooks can join ``spicyentities_*`` views
  seamlessly against SpicyRegs and Congressional Tech tables.
- Compact ``publishable``-only Parquet + JSON lookup pack export for zero-server
  browser consumption in SpicyGov Explorer and Congressional Tech.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from typing import Any
from urllib.parse import quote, unquote, urlsplit
from uuid import uuid4

import duckdb
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import write_table

CATALOG_URN = "urn:spicyentities:catalog"
OUTPUT_SET_EXT = "urn:ddk:catalog:output-set"

#: Canonical metadata for SpicyEntities identifier systems (derived from RefSpec REF-082..086).
SCHEME_METADATA: dict[str, dict[str, Any]] = {
    "bioguide": {
        "label": "Bioguide ID",
        "concept": "urn:ddk:legislative:concept:bioguide-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://bioguide.congress.gov/search/bio/$1",
        "spicygov_tables": [("members", "bioguide_id"), ("bill_cosponsors", "bioguide_id")],
        "ct_path": "/archive/members/$1",
    },
    "bioguide_previous": {
        "label": "Bioguide ID (prior tenure)",
        "concept": "urn:ddk:legislative:concept:bioguide-previous-id",
        "multiplicity": "multiple",
        "resolver": "https://bioguide.congress.gov/search/bio/$1",
    },
    "fec_candidate": {
        "label": "FEC Candidate ID",
        "concept": "urn:ddk:fec:concept:candidate-id",
        "multiplicity": "multiple",
        "resolver": "https://www.fec.gov/data/candidate/$1/",
        "spicygov_tables": [("fec_candidate_history", "candidate_id"), ("fec_candidates", "candidate_id")],
    },
    "fec_committee": {
        "label": "FEC Committee ID",
        "concept": "urn:ddk:fec:concept:committee-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.fec.gov/data/committee/$1/",
        "spicygov_tables": [("fec_committees", "committee_id"), ("fec_committee_summary", "committee_id")],
    },
    "sam": {
        "label": "SAM.gov UEI",
        "concept": "urn:ddk:entity:concept:uei",
        "multiplicity": "once_per_entity",
        "resolver": "https://sam.gov/search/?index=ei&q=$1",
        "spicygov_tables": [("sam_entities", "uei"), ("usaspending_awards", "recipient_uei")],
    },
    "sec": {
        "label": "SEC CIK",
        "concept": "urn:ddk:corporate:concept:sec-cik",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=$1",
        "spicygov_tables": [("sec_companies", "cik"), ("sec_filings", "cik")],
    },
    "sec_person": {
        "label": "SEC Reporting Owner CIK",
        "concept": "urn:ddk:corporate:concept:sec-cik",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=$1",
    },
    "ein": {
        "label": "IRS EIN",
        "concept": "urn:ddk:entity:concept:ein",
        "multiplicity": "multiple",
        "resolver": None,
        "spicygov_tables": [("irs_990_filings", "ein"), ("irs_eo_bmf", "ein")],
    },
    "lei": {
        "label": "GLEIF LEI",
        "concept": "urn:ddk:corporate:concept:lei",
        "multiplicity": "once_per_entity",
        "resolver": "https://search.gleif.org/#/record/$1",
    },
    "fdic_cert": {
        "label": "FDIC Cert",
        "concept": "urn:ddk:corporate:concept:fdic-cert",
        "multiplicity": "once_per_entity",
        "resolver": "https://banks.data.fdic.gov/bankfind-suite/bankfind/details/$1",
    },
    "nppes": {
        "label": "CMS NPI",
        "concept": "urn:ddk:healthcare:concept:npi",
        "multiplicity": "once_per_entity",
        "resolver": "https://npiregistry.cms.hhs.gov/provider-view/$1",
    },
    "lda_lobbyist": {
        "label": "LDA Lobbyist ID",
        "concept": "urn:ddk:lobbying:concept:lda-lobbyist-id",
        "multiplicity": "multiple",
        "resolver": None,
        "spicygov_tables": [("lobbying_filings", "lobbyist_id")],
    },
    "lda_registrant": {
        "label": "LDA Registrant ID",
        "concept": "urn:ddk:lobbying:concept:lda-registrant-id",
        "multiplicity": "multiple",
        "resolver": None,
        "spicygov_tables": [("lobbying_filings", "registrant_id")],
    },
    "lda_client": {
        "label": "LDA Client ID",
        "concept": "urn:ddk:lobbying:concept:lda-client-id",
        "multiplicity": "multiple",
        "resolver": None,
        "spicygov_tables": [("lobbying_filings", "client_id")],
    },
    "ct_witness_appearance": {
        "label": "CT Witness Appearance Key",
        "concept": "urn:ddk:legislative:concept:witness-key",
        "multiplicity": "multiple",
        "resolver": None,
        "ct_path": "/archive/witnesses/$1",
    },
    "federal_register_agency": {
        "label": "Federal Register Agency ID",
        "concept": "urn:ddk:regulatory:concept:federal-register-agency-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.federalregister.gov/agencies/$1",
        "spicygov_tables": [("federal_register", "agency_ids")],
    },
    "federal_agencies": {
        "label": "Federal Register Agency Slug",
        "concept": "urn:ddk:regulatory:concept:agency-slug",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.federalregister.gov/agencies/$1",
    },
    "regulations_gov_agency": {
        "label": "Regulations.gov Agency Code",
        "concept": "urn:ddk:regulatory:concept:agency-code",
        "multiplicity": "multiple",
        "resolver": "https://www.regulations.gov/search?filter=$1",
        "spicygov_tables": [("dockets", "agency_id"), ("documents", "agency_id")],
    },
    "house_committee": {
        "label": "Congressional Committee Code",
        "concept": "urn:ddk:legislative:concept:committee-code",
        "multiplicity": "once_per_entity",
        "resolver": None,
        "spicygov_tables": [("committee_rosters", "committee_code")],
        "ct_path": "/archive/committees/$1",
    },
    "thomas_committee": {
        "label": "THOMAS Committee ID",
        "concept": "urn:ddk:legislative:concept:thomas-committee-id",
        "multiplicity": "multiple",
        "resolver": None,
    },
    "wikidata": {
        "label": "Wikidata QID",
        "concept": "urn:ddk:entity:concept:wikidata-qid",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.wikidata.org/wiki/$1",
    },
    "wikidata_org": {
        "label": "Wikidata QID",
        "concept": "urn:ddk:entity:concept:wikidata-qid",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.wikidata.org/wiki/$1",
    },
    "wikipedia": {
        "label": "Wikipedia",
        "concept": "urn:ddk:entity:concept:wikipedia-title",
        "multiplicity": "multiple",
        "resolver": "https://en.wikipedia.org/wiki/$1",
    },
    "ror": {
        "label": "ROR ID",
        "concept": "urn:ddk:education:concept:ror-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://ror.org/$1",
    },
    "lcnaf": {
        "label": "Library of Congress NAF",
        "concept": "urn:ddk:entity:concept:lcnaf-id",
        "multiplicity": "multiple",
        "resolver": "https://id.loc.gov/authorities/names/$1.html",
    },
    "fjc": {
        "label": "FJC Judge NID",
        "concept": "urn:ddk:judicial:concept:fjc-nid",
        "multiplicity": "once_per_entity",
        "resolver": None,
        "spicygov_tables": [("fjc_judges", "nid")],
    },
    "courtlistener_court": {
        "label": "CourtListener Court ID",
        "concept": "urn:ddk:judicial:concept:courtlistener-court-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.courtlistener.com/api/rest/v4/courts/$1/",
    },
    "courtlistener_person": {
        "label": "CourtListener Person ID",
        "concept": "urn:ddk:judicial:concept:courtlistener-person-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.courtlistener.com/api/rest/v4/people/$1/",
        "spicygov_tables": [("court_people", "person_id"), ("court_people_positions", "person_id")],
    },
    "scdb_justice": {
        "label": "SCDB Justice ID",
        "concept": "urn:ddk:judicial:concept:scdb-justice-id",
        "multiplicity": "once_per_entity",
        "resolver": None,
        "spicygov_tables": [("scdb_justice_votes", "justice"), ("scdb_cases", "maj_opin_writer")],
    },
    "senate_nomination": {
        "label": "Senate Nomination ID",
        "concept": "urn:ddk:legislative:concept:nomination-id",
        "multiplicity": "multiple",
        "resolver": None,
        "spicygov_tables": [("nominations", "nomination_id")],
    },
    "pacer_pcl_court": {
        "label": "PACER PCL Court ID",
        "concept": "urn:ddk:judicial:concept:pacer-pcl-court-id",
        "multiplicity": "once_per_entity",
        "resolver": None,
    },
    "ipeds_unitid": {
        "label": "IPEDS Unit ID",
        "concept": "urn:ddk:education:concept:ipeds-unitid",
        "multiplicity": "once_per_entity",
        "resolver": "https://nces.ed.gov/collegenavigator/?id=$1",
    },
    "opeid": {
        "label": "FSA OPEID",
        "concept": "urn:ddk:education:concept:opeid",
        "multiplicity": "multiple",
        "resolver": None,
    },
    "govtrack": {
        "label": "GovTrack ID",
        "concept": "urn:ddk:legislative:concept:govtrack-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.govtrack.us/congress/members/$1",
    },
    "icpsr": {
        "label": "Voteview ICPSR ID",
        "concept": "urn:ddk:legislative:concept:icpsr-id",
        "multiplicity": "multiple",
        "resolver": "https://voteview.com/person/$1",
    },
    "opensecrets": {
        "label": "OpenSecrets CID",
        "concept": "urn:ddk:campaign-finance:concept:opensecrets-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.opensecrets.org/members-of-congress/summary?cid=$1",
    },
    "votesmart": {
        "label": "VoteSmart ID",
        "concept": "urn:ddk:campaign-finance:concept:votesmart-id",
        "multiplicity": "once_per_entity",
        "resolver": None,
    },
    "ballotpedia": {
        "label": "Ballotpedia",
        "concept": "urn:ddk:campaign-finance:concept:ballotpedia-title",
        "multiplicity": "multiple",
        "resolver": "https://ballotpedia.org/$1",
    },
    "cspan": {
        "label": "C-SPAN ID",
        "concept": "urn:ddk:legislative:concept:cspan-id",
        "multiplicity": "once_per_entity",
        "resolver": "https://www.c-span.org/person/?$1",
    },
    "bonica_rid": {
        "label": "DIME Bonica RID",
        "concept": "urn:ddk:campaign-finance:concept:bonica-rid",
        "multiplicity": "once_per_entity",
        "resolver": None,
    },
    "house_history": {
        "label": "House History ID",
        "concept": "urn:ddk:legislative:concept:house-history-id",
        "multiplicity": "multiple",
        "resolver": None,
    },
    "thomas": {
        "label": "THOMAS ID",
        "concept": "urn:ddk:legislative:concept:thomas-id",
        "multiplicity": "once_per_entity",
        "resolver": None,
    },
    "lis": {
        "label": "Senate LIS ID",
        "concept": "urn:ddk:legislative:concept:lis-id",
        "multiplicity": "once_per_entity",
        "resolver": None,
    },
    "fpds_agency": {
        "label": "FPDS Agency Code",
        "concept": "urn:ddk:fiscal:concept:fpds-agency-code",
        "multiplicity": "multiple",
        "resolver": None,
    },
    "federal_hierarchy_org": {
        "label": "Federal Hierarchy Org ID",
        "concept": "urn:ddk:fiscal:concept:federal-hierarchy-org-id",
        "multiplicity": "multiple",
        "resolver": None,
    },
}

#: Friendly aliases accepted by resolve_identifier (e.g. "uei" -> "sam", "cik" -> "sec").
SCHEME_ALIASES: dict[str, str] = {
    "uei": "sam",
    "sam_uei": "sam",
    "cik": "sec",
    "sec_cik": "sec",
    "npi": "nppes",
    "bioguide_id": "bioguide",
    "committee_id": "fec_committee",
    "candidate_id": "fec_candidate",
    "committee_code": "house_committee",
    "witness_key": "ct_witness_appearance",
    "lobbyist_id": "lda_lobbyist",
    "registrant_id": "lda_registrant",
    "client_id": "lda_client",
    "agency_code": "regulations_gov_agency",
    "fr_agency": "federal_register_agency",
    "fr_id": "federal_register_agency",
    "fjc_nid": "fjc",
    "courtlistener_person_id": "courtlistener_person",
    "scdb_justice_id": "scdb_justice",
    "nomination_id": "senate_nomination",
    "senate_nomination_id": "senate_nomination",
}


class SpicyEntitiesCatalogError(RuntimeError):
    """Raised when a SpicyEntities catalog fails discovery or cryptographic verification."""


def normalize_scheme(scheme: str) -> str:
    key = scheme.strip().lower().replace("-", "_")
    return SCHEME_ALIASES.get(key, key)


def resolve_external_url(source_system: str, source_identifier: str) -> str | None:
    meta = SCHEME_METADATA.get(source_system)
    if not meta:
        return None
    template = meta.get("resolver")
    if not template:
        return None
    return template.replace("$1", quote(source_identifier, safe=":/@"))


def _discover_pinned_generation(directory: Path, expected_lock_sha256: str) -> Path | None:
    resolved = directory.resolve(strict=True)
    gen_roots: list[Path] = []
    if resolved.name == "catalog" and resolved.parent.parent.name.endswith(".generations"):
        gen_roots.append(resolved.parent.parent)
    sibling = directory.parent / f".{directory.name}.generations"
    if sibling.is_dir():
        gen_roots.append(sibling)
    if resolved.name.endswith(".generations"):
        gen_roots.append(resolved)
    seen: set[Path] = set()
    for gen_root in gen_roots:
        r = gen_root.resolve()
        if r in seen:
            continue
        seen.add(r)
        try:
            entries = sorted(r.iterdir())[:64]
        except OSError:
            continue
        for child in entries:
            if child.is_symlink() or not child.is_dir():
                continue
            cand = child / "catalog" if (child / "catalog" / "catalog.lock.json").is_file() else child
            lock_file = cand / "catalog.lock.json"
            if not lock_file.is_file() or lock_file.is_symlink():
                continue
            if sha256(lock_file.read_bytes()).hexdigest() == expected_lock_sha256:
                return cand.resolve(strict=True)
    return None


def discover_catalog_dir(explicit: str | Path | None = None) -> Path:
    """Locate the local compiled SpicyEntities catalog directory."""
    candidates: list[Path] = []
    if explicit is not None:
        candidates.append(Path(explicit).expanduser())
    env_dir = os.environ.get("SPICYENTITIES_CATALOG_DIR", "").strip()
    if env_dir:
        candidates.append(Path(env_dir).expanduser())
    # Standard local workspace artifact locations relative to repo / ~/Work
    here = Path(__file__).resolve()
    for ancestor in here.parents[:5]:
        candidates.append(ancestor / "artifacts" / "spicyentities-cat-20261204" / "spicyentities-cat")
    candidates.append(Path.home() / "Work" / "artifacts" / "spicyentities-cat-20261204" / "spicyentities-cat")
    for cand in candidates:
        if (cand / "catalog.lock.json").is_file():
            return cand
    raise SpicyEntitiesCatalogError(
        "Could not locate compiled SpicyEntities catalog (set SPICYENTITIES_CATALOG_DIR "
        "or pass catalog_dir explicitly)."
    )


def _file_uri_to_path(uri: str) -> Path:
    if uri.startswith("file://"):
        return Path(unquote(urlsplit(uri).path))
    return Path(uri)


def _escape_sql_path(path: Path) -> str:
    return str(path).replace("'", "''")


@dataclass(frozen=True)
class VerifiedCatalog:
    directory: Path
    lock_sha256: str
    catalog_id: str
    as_of: str | None
    table_paths: dict[str, Path]


class SpicyEntitiesCatalog:
    """Digest-verified DuckDB reader over a compiled SpicyEntities DDK catalog."""

    def __init__(self, verified: VerifiedCatalog) -> None:
        self._verified = verified
        self._con = duckdb.connect(database=":memory:")

    @classmethod
    def open(
        cls,
        catalog_dir: str | Path | None = None,
        *,
        expected_lock_sha256: str | None = None,
    ) -> SpicyEntitiesCatalog:
        raw_dir = discover_catalog_dir(catalog_dir)
        root = raw_dir.resolve(strict=True)
        lock_file = root / "catalog.lock.json"
        if not lock_file.is_file():
            raise SpicyEntitiesCatalogError(f"Missing catalog.lock.json in {root}")
        lock_bytes = lock_file.read_bytes()
        digest = sha256(lock_bytes).hexdigest()
        if expected_lock_sha256 is not None and digest != expected_lock_sha256:
            matched = _discover_pinned_generation(raw_dir, expected_lock_sha256)
            if matched is None:
                raise SpicyEntitiesCatalogError(
                    f"SpicyEntities catalog lock {digest} does not match pinned {expected_lock_sha256}"
                )
            root = matched
            lock_bytes = (root / "catalog.lock.json").read_bytes()
            digest = sha256(lock_bytes).hexdigest()
            if digest != expected_lock_sha256:
                raise SpicyEntitiesCatalogError("Matched generation lock digest mismatch")

        lock_doc = json.loads(lock_bytes)
        inventory = {
            row["path"]: row["sha256"]
            for row in (lock_doc.get("extensions") or {}).get(OUTPUT_SET_EXT, ())
            if isinstance(row, dict) and "path" in row and "sha256" in row
        }
        for req in ("catalog.ddk.json", "catalog.report.json"):
            if req not in inventory:
                raise SpicyEntitiesCatalogError(f"Catalog lock missing required output-set entry {req!r}")
            body = (root / req).read_bytes()
            if sha256(body).hexdigest() != inventory[req]:
                raise SpicyEntitiesCatalogError(f"Catalog artifact {req!r} failed SHA-256 verification")

        report = json.loads((root / "catalog.report.json").read_bytes())
        if report.get("decision") != "passed":
            raise SpicyEntitiesCatalogError(f"Catalog report decision is {report.get('decision')!r}, expected 'passed'")

        catalog = json.loads((root / "catalog.ddk.json").read_bytes())
        if catalog.get("id") != CATALOG_URN:
            raise SpicyEntitiesCatalogError(f"Unexpected catalog id {catalog.get('id')!r}, expected {CATALOG_URN!r}")

        reps_by_ver = {r["version"]: r for r in catalog.get("representations", ())}
        vers_by_ds = {v["dataset"]: v for v in catalog.get("versions", ())}
        table_paths: dict[str, Path] = {}
        for ds in catalog.get("datasets", ()):
            alias = ds.get("alias")
            if not isinstance(alias, str):
                continue
            ver = vers_by_ds.get(alias)
            rep = reps_by_ver.get(ver["id"]) if ver else None
            loc = rep.get("location") if isinstance(rep, dict) else None
            if isinstance(loc, str) and loc.endswith(".parquet"):
                p = _file_uri_to_path(loc)
                if p.is_file():
                    table_paths[alias] = p

        # Read effective as_of date from answers/entity-resolution if present
        as_of: str | None = None
        if "answers/entity-resolution" in table_paths:
            con = duckdb.connect(database=":memory:")
            row = con.execute(
                f"SELECT CAST(as_of AS VARCHAR) FROM read_parquet('{_escape_sql_path(table_paths['answers/entity-resolution'])}') LIMIT 1"
            ).fetchone()
            if row and row[0]:
                as_of = str(row[0])
            con.close()

        return cls(VerifiedCatalog(root, digest, CATALOG_URN, as_of, table_paths))

    @property
    def lock_sha256(self) -> str:
        return self._verified.lock_sha256

    @property
    def catalog_dir(self) -> Path:
        return self._verified.directory

    @property
    def as_of(self) -> str | None:
        return self._verified.as_of

    @property
    def table_paths(self) -> dict[str, Path]:
        return dict(self._verified.table_paths)

    def _pq(self, alias: str) -> str:
        path = self._verified.table_paths.get(alias)
        if path is None:
            raise SpicyEntitiesCatalogError(f"Dataset {alias!r} is absent from compiled catalog")
        return f"read_parquet('{_escape_sql_path(path)}')"

    @staticmethod
    def _audience_ok(row_audience: str | None, requested: str) -> bool:
        if requested == "local":
            return True
        return row_audience == "publishable"

    def _audience_clause(self, col: str, audience: str) -> str:
        if audience == "local":
            return "TRUE"
        if audience == "publishable":
            return f"{col} = 'publishable'"
        raise ValueError(f"Invalid audience {audience!r}; expected 'publishable' or 'local'")

    def resolve_identifier(
        self,
        source_system: str,
        source_identifier: str,
        *,
        entity_kind: str | None = None,
        audience: str = "publishable",
        include_dossier: bool = True,
    ) -> dict[str, Any]:
        """Resolve a native source identifier to its SpicyEntities identity & optional dossier."""
        system = normalize_scheme(source_system)
        ident = source_identifier.strip()
        if not ident:
            return {"resolved": False, "reason": "empty_identifier", "source_system": system}

        kind_sql = "AND entity_kind = ?" if entity_kind else ""
        params: list[Any] = [system, ident] + ([entity_kind] if entity_kind else [])
        rows = self._con.execute(
            f"""
            SELECT entity_kind, source_system, source_identifier,
                   COALESCE(person_id, org_id) AS entity_id,
                   is_primary, CAST(valid_from AS VARCHAR), CAST(valid_through AS VARCHAR)
            FROM {self._pq('linked/entity-identifiers')}
            WHERE source_system = ? AND source_identifier = ? {kind_sql}
            ORDER BY valid_through IS NOT NULL, is_primary DESC, entity_id
            """,
            params,
        ).fetchall()

        if not rows:
            return {
                "resolved": False,
                "reason": "not_found",
                "source_system": system,
                "source_identifier": ident,
                "catalog_lock_sha256": self.lock_sha256,
            }

        matches: list[dict[str, Any]] = []
        withheld_count = 0
        for row in rows:
            ent_kind, src_sys, src_id, ent_id, is_primary, vf, vt = row
            dossier = self.entity_dossier(ent_id, audience=audience) if include_dossier else self._entity_summary(ent_id, audience=audience)
            if not dossier.get("resolved"):
                if dossier.get("reason") == "internal_evidence_only":
                    withheld_count += 1
                continue
            matches.append({
                "matched_identifier": {
                    "source_system": src_sys,
                    "source_identifier": src_id,
                    "entity_kind": ent_kind,
                    "is_primary": bool(is_primary),
                    "valid_from": vf,
                    "valid_through": vt,
                    "multiplicity": (SCHEME_METADATA.get(src_sys) or {}).get("multiplicity"),
                    "external_url": resolve_external_url(src_sys, src_id),
                },
                "entity": dossier,
            })

        if not matches and withheld_count > 0:
            return {
                "resolved": False,
                "reason": "internal_evidence_only",
                "withheld_matches": withheld_count,
                "source_system": system,
                "source_identifier": ident,
                "catalog_lock_sha256": self.lock_sha256,
            }

        return {
            "resolved": bool(matches),
            "source_system": system,
            "source_identifier": ident,
            "match_count": len(matches),
            "withheld_matches": withheld_count,
            "matches": matches,
            "catalog_lock_sha256": self.lock_sha256,
            "as_of": self.as_of,
        }

    @staticmethod
    def _parse_entity_id_list(val: Any) -> list[str]:
        if val is None:
            return []
        if isinstance(val, str):
            text = val.strip()
            if not text:
                return []
            if text.startswith("["):
                try:
                    parsed = json.loads(text)
                    if isinstance(parsed, list):
                        return [str(x).strip() for x in parsed if str(x).strip()]
                except json.JSONDecodeError:
                    pass
            return [tok for tok in re.split(r"[\s,|]+", text) if tok]
        if isinstance(val, (list, tuple)):
            return [str(x).strip() for x in val if str(x).strip()]
        return [str(val).strip()] if str(val).strip() else []

    def _entity_summary(self, entity_id: str, *, audience: str = "publishable") -> dict[str, Any]:
        res = self._con.execute(
            f"""
            SELECT entity_id, entity_kind, status, resolution_status, current_entity_id,
                   successor_entity_ids, current_successor_entity_ids, audience, CAST(as_of AS VARCHAR)
            FROM {self._pq('answers/entity-resolution')}
            WHERE entity_id = ?
            """,
            [entity_id],
        ).fetchone()
        if not res:
            return {"resolved": False, "reason": "not_found", "entity_id": entity_id}
        eid, ekind, status, res_status, cur_id, succ_ids, cur_succ_ids, row_aud, as_of = res
        if not self._audience_ok(row_aud, audience):
            return {"resolved": False, "reason": "internal_evidence_only", "entity_id": eid}

        detail: dict[str, Any] = {}
        if ekind == "person":
            p = self._con.execute(
                f"SELECT canonical_name, primary_role, birth_year, status, audience FROM {self._pq('linked/people')} WHERE person_id = ?",
                [eid],
            ).fetchone()
            if p:
                detail = {"canonical_name": p[0], "primary_role": p[1], "birth_year": p[2]}
        else:
            o = self._con.execute(
                f"SELECT canonical_name, org_kind, parent_org_id, state, country, status, audience FROM {self._pq('linked/organizations')} WHERE org_id = ?",
                [eid],
            ).fetchone()
            if o:
                detail = {"canonical_name": o[0], "org_kind": o[1], "parent_org_id": o[2], "state": o[3], "country": o[4]}

        return {
            "resolved": True,
            "entity_id": eid,
            "entity_kind": ekind,
            "status": status,
            "resolution_status": res_status,
            "current_entity_id": cur_id,
            "successor_entity_ids": self._parse_entity_id_list(succ_ids),
            "current_successor_entity_ids": self._parse_entity_id_list(cur_succ_ids),
            "audience": row_aud,
            "as_of": as_of,
            **detail,
        }

    def entity_dossier(
        self,
        entity_id: str,
        *,
        audience: str = "publishable",
        relationship_limit: int = 50,
    ) -> dict[str, Any]:
        """Return a complete, audience-safe entity dossier for ``person:...`` or ``org:...``."""
        summary = self._entity_summary(entity_id, audience=audience)
        if not summary.get("resolved"):
            return summary

        id_col = "person_id" if summary["entity_kind"] == "person" else "org_id"
        id_rows = self._con.execute(
            f"""
            SELECT source_system, source_identifier, is_primary,
                   CAST(valid_from AS VARCHAR), CAST(valid_through AS VARCHAR)
            FROM {self._pq('linked/entity-identifiers')}
            WHERE {id_col} = ?
            ORDER BY is_primary DESC, source_system, source_identifier
            """,
            [entity_id],
        ).fetchall()
        identifiers = []
        spicygov_links: list[dict[str, str]] = []
        ct_links: list[dict[str, str]] = []
        for sys_name, val, is_prim, vf, vt in id_rows:
            meta = SCHEME_METADATA.get(sys_name) or {}
            identifiers.append({
                "source_system": sys_name,
                "label": meta.get("label", sys_name),
                "source_identifier": val,
                "concept": meta.get("concept"),
                "multiplicity": meta.get("multiplicity"),
                "is_primary": bool(is_prim),
                "valid_from": vf,
                "valid_through": vt,
                "external_url": resolve_external_url(sys_name, val),
            })
            for tbl, col in meta.get("spicygov_tables", ()):
                spicygov_links.append({"table": tbl, "column": col, "value": val, "source_system": sys_name})
            if meta.get("ct_path"):
                ct_links.append({"path": meta["ct_path"].replace("$1", quote(val, safe="")), "source_system": sys_name, "value": val})

        labels = [
            {
                "label_kind": r[0],
                "label": r[1],
                "tenure": r[2],
                "valid_from": r[3],
                "valid_through": r[4],
            }
            for r in self._con.execute(
                f"""
                SELECT label_kind, label, tenure, CAST(valid_from AS VARCHAR), CAST(valid_through AS VARCHAR)
                FROM {self._pq('linked/entity-labels')}
                WHERE entity_id = ?
                ORDER BY label_kind, valid_from NULLS FIRST, label
                LIMIT 50
                """,
                [entity_id],
            ).fetchall()
        ]

        lifecycle = [
            {
                "event_id": r[0],
                "event_kind": r[1],
                "effective_on": r[2],
                "related_entity_id": r[3],
                "evidence": r[4],
            }
            for r in self._con.execute(
                f"""
                SELECT event_id, event_kind, CAST(effective_on AS VARCHAR), related_entity_id, evidence
                FROM {self._pq('linked/entity-lifecycle-events')}
                WHERE entity_id = ? OR related_entity_id = ?
                ORDER BY effective_on NULLS LAST, event_id
                LIMIT 50
                """,
                [entity_id, entity_id],
            ).fetchall()
        ]

        aud_clause = self._audience_clause("audience", audience)
        relationships = [
            {
                "relationship_type": r[0],
                "direction": "outgoing" if r[1] == entity_id else "incoming",
                "subject_entity_id": r[1],
                "object_entity_id": r[2],
                "role_detail": r[3],
                "valid_from": r[4],
                "valid_through": r[5],
                "is_current": bool(r[6]),
                "assumed_open": bool(r[7]),
                "asserted_by": r[8],
                "episode_count": int(r[9]) if r[9] is not None else 1,
            }
            for r in self._con.execute(
                f"""
                SELECT relationship_type, subject_entity_id, object_entity_id, role_detail,
                       CAST(valid_from AS VARCHAR), CAST(valid_through AS VARCHAR),
                       is_current, assumed_open, asserted_by, episode_count
                FROM {self._pq('answers/projected-relationships')}
                WHERE (subject_entity_id = ? OR object_entity_id = ?) AND {aud_clause}
                ORDER BY is_current DESC, valid_from DESC NULLS LAST, relationship_type
                LIMIT ?
                """,
                [entity_id, entity_id, relationship_limit],
            ).fetchall()
        ]

        # Non-retracted judgements touching any of this entity's identifiers
        judgements: list[dict[str, Any]] = []
        if id_rows:
            judgements = [
                {
                    "judgement_id": r[0],
                    "left": {"system": r[1], "id": r[2]},
                    "right": {"system": r[3], "id": r[4]},
                    "judgement": r[5],
                    "evidence_grade": r[6],
                    "method_version": r[7],
                    "actor": r[8],
                    "rationale": r[9],
                }
                for r in self._con.execute(
                    f"""
                    WITH my_ids AS (
                        SELECT source_system, source_identifier
                        FROM {self._pq('linked/entity-identifiers')}
                        WHERE {id_col} = ?
                    )
                    SELECT j.judgement_id, j.left_source_system, j.left_source_identifier,
                           j.right_source_system, j.right_source_identifier,
                           j.judgement, j.evidence_grade, j.method_version, j.actor, j.rationale
                    FROM {self._pq('linked/entity-judgements')} j
                    WHERE j.retracted_at IS NULL AND {self._audience_clause('j.audience', audience)}
                      AND (
                        EXISTS (SELECT 1 FROM my_ids m WHERE m.source_system = j.left_source_system AND m.source_identifier = j.left_source_identifier)
                        OR EXISTS (SELECT 1 FROM my_ids m WHERE m.source_system = j.right_source_system AND m.source_identifier = j.right_source_identifier)
                      )
                    ORDER BY j.evidence_grade, j.judgement_id
                    LIMIT 50
                    """,
                    [entity_id],
                ).fetchall()
            ]

        # Witness appearance decisions (REF-085 replacement for frozen person_identity_decisions)
        witness_decisions: list[dict[str, Any]] = []
        if summary["entity_kind"] == "person" and "answers/witness-appearance-decisions" in self._verified.table_paths:
            lda_ids = [r[1] for r in id_rows if r[0] == "lda_lobbyist"]
            wit_keys = [r[1] for r in id_rows if r[0] == "ct_witness_appearance"]
            if lda_ids or wit_keys:
                witness_decisions = self.resolve_witness_lobbyist(
                    witness_keys=wit_keys or None,
                    lda_lobbyist_ids=lda_ids or None,
                    audience=audience,
                )["decisions"]

        return {
            **summary,
            "identifiers": identifiers,
            "labels": labels,
            "lifecycle_events": lifecycle,
            "judgements": judgements,
            "relationships": relationships,
            "witness_decisions": witness_decisions,
            "cross_stack_links": {
                "spicygov_tables": spicygov_links,
                "congressional_tech": ct_links,
            },
            "catalog_lock_sha256": self.lock_sha256,
        }

    def search_entities(
        self,
        query: str,
        *,
        entity_kind: str | None = None,
        audience: str = "publishable",
        limit: int = 20,
    ) -> dict[str, Any]:
        """Search entities by canonical name, historical alias/label, or exact identifier."""
        q = query.strip()
        if not q:
            return {"query": q, "results": [], "catalog_lock_sha256": self.lock_sha256}
        pat = f"%{q.lower()}%"
        results: list[dict[str, Any]] = []
        seen: set[str] = set()
        aud_p = self._audience_clause("p.audience", audience)
        aud_o = self._audience_clause("o.audience", audience)

        # 1. Exact identifier hits first
        id_rows = self._con.execute(
            f"""
            SELECT i.entity_kind, i.source_system, i.source_identifier, COALESCE(i.person_id, i.org_id) AS entity_id
            FROM {self._pq('linked/entity-identifiers')} i
            WHERE lower(i.source_identifier) = lower(?)
            {"AND i.entity_kind = ?" if entity_kind else ""}
            LIMIT ?
            """,
            [q] + ([entity_kind] if entity_kind else []) + [limit],
        ).fetchall()
        for ekind, src_sys, src_id, eid in id_rows:
            if eid in seen:
                continue
            summary = self._entity_summary(eid, audience=audience)
            if not summary.get("resolved"):
                continue
            seen.add(eid)
            results.append({**summary, "match_basis": f"identifier:{src_sys}={src_id}"})

        remaining = max(0, limit - len(results))
        if remaining > 0 and entity_kind in (None, "person"):
            p_rows = self._con.execute(
                f"""
                SELECT p.person_id, p.canonical_name, p.primary_role, p.birth_year, p.status, p.audience
                FROM {self._pq('linked/people')} p
                WHERE {aud_p}
                  AND (lower(p.canonical_name) LIKE ? OR lower(p.normalized_name) LIKE ?)
                ORDER BY (lower(p.canonical_name) = ?) DESC, length(p.canonical_name), p.canonical_name
                LIMIT ?
                """,
                [pat, pat, q.lower(), remaining],
            ).fetchall()
            for pid, cname, role, byear, status, aud in p_rows:
                if pid in seen:
                    continue
                seen.add(pid)
                results.append({
                    "entity_id": pid,
                    "entity_kind": "person",
                    "canonical_name": cname,
                    "primary_role": role,
                    "birth_year": byear,
                    "status": status,
                    "audience": aud,
                    "match_basis": "canonical_name",
                })

        remaining = max(0, limit - len(results))
        if remaining > 0 and entity_kind in (None, "organization"):
            o_rows = self._con.execute(
                f"""
                SELECT o.org_id, o.canonical_name, o.org_kind, o.state, o.country, o.status, o.audience
                FROM {self._pq('linked/organizations')} o
                WHERE {aud_o} AND lower(o.canonical_name) LIKE ?
                ORDER BY (lower(o.canonical_name) = ?) DESC, length(o.canonical_name), o.canonical_name
                LIMIT ?
                """,
                [pat, q.lower(), remaining],
            ).fetchall()
            for oid, cname, okind, st, ctry, status, aud in o_rows:
                if oid in seen:
                    continue
                seen.add(oid)
                results.append({
                    "entity_id": oid,
                    "entity_kind": "organization",
                    "canonical_name": cname,
                    "org_kind": okind,
                    "state": st,
                    "country": ctry,
                    "status": status,
                    "audience": aud,
                    "match_basis": "canonical_name",
                })

        remaining = max(0, limit - len(results))
        if remaining > 0:
            kind_clause = "AND l.entity_kind = ?" if entity_kind else ""
            l_rows = self._con.execute(
                f"""
                SELECT DISTINCT l.entity_id, l.entity_kind, l.label, l.label_kind
                FROM {self._pq('linked/entity-labels')} l
                WHERE lower(l.label) LIKE ? {kind_clause}
                LIMIT ?
                """,
                [pat] + ([entity_kind] if entity_kind else []) + [remaining * 2],
            ).fetchall()
            for eid, _ekind, lbl, lkind in l_rows:
                if eid in seen or len(results) >= limit:
                    continue
                summary = self._entity_summary(eid, audience=audience)
                if not summary.get("resolved"):
                    continue
                seen.add(eid)
                results.append({**summary, "match_basis": f"label:{lkind}={lbl}"})

        return {
            "query": q,
            "audience": audience,
            "count": len(results),
            "results": results[:limit],
            "catalog_lock_sha256": self.lock_sha256,
            "as_of": self.as_of,
        }

    def resolve_witness_lobbyist(
        self,
        *,
        witness_key: str | None = None,
        witness_keys: list[str] | None = None,
        lda_lobbyist_id: str | None = None,
        lda_lobbyist_ids: list[str] | None = None,
        audience: str = "publishable",
        limit: int = 50,
    ) -> dict[str, Any]:
        """Query verified witness<->LDA lobbyist decisions from SpicyEntities (REF-085)."""
        wkeys = list(witness_keys or ())
        if witness_key:
            wkeys.append(witness_key.strip())
        lids = list(lda_lobbyist_ids or ())
        if lda_lobbyist_id:
            lids.append(lda_lobbyist_id.strip())

        clauses = [self._audience_clause("audience", audience)]
        params: list[Any] = []
        if wkeys and lids:
            w_ph = ",".join("?" for _ in wkeys)
            l_ph = ",".join("?" for _ in lids)
            clauses.append(f"(witness_key IN ({w_ph}) OR lda_lobbyist_id IN ({l_ph}))")
            params.extend(wkeys)
            params.extend(lids)
        elif wkeys:
            w_ph = ",".join("?" for _ in wkeys)
            clauses.append(f"witness_key IN ({w_ph})")
            params.extend(wkeys)
        elif lids:
            l_ph = ",".join("?" for _ in lids)
            clauses.append(f"lda_lobbyist_id IN ({l_ph})")
            params.extend(lids)

        params.append(limit)
        rows = self._con.execute(
            f"""
            SELECT decision_event_id, CAST(as_of AS VARCHAR), decision, rule,
                   witness_key, witness_key_status, witness_key_current,
                   lda_lobbyist_id, occasion, appearance_source,
                   meeting_event_id, chamber, house_event_id, ct_person_key_display,
                   disposition, ruling, audience
            FROM {self._pq('answers/witness-appearance-decisions')}
            WHERE {' AND '.join(clauses)}
            ORDER BY decision_event_id
            LIMIT ?
            """,
            params,
        ).fetchall()

        decisions = [
            {
                "decision_event_id": r[0],
                "as_of": r[1],
                "decision": r[2],
                "rule": r[3],
                "witness_key": r[4],
                "witness_key_status": r[5],
                "witness_key_current": r[6],
                "lda_lobbyist_id": r[7],
                "occasion": r[8],
                "appearance_source": r[9],
                "meeting_event_id": r[10],
                "chamber": r[11],
                "house_event_id": r[12],
                "ct_person_key_display": r[13],
                "disposition": r[14],
                "ruling": r[15],
                "audience": r[16],
            }
            for r in rows
        ]
        return {
            "count": len(decisions),
            "audience": audience,
            "decisions": decisions,
            "catalog_lock_sha256": self.lock_sha256,
            "as_of": self.as_of,
        }

    def register_duckdb_views(
        self,
        con: duckdb.DuckDBPyConnection,
        *,
        prefix: str = "spicyentities_",
        audience: str = "publishable",
    ) -> list[str]:
        """Register audience-filtered SpicyEntities views on an existing DuckDB connection."""
        aud = self._audience_clause("audience", audience)
        registered: list[str] = []

        view_defs: list[tuple[str, str, str]] = [
            ("people", "linked/people", f"SELECT * FROM {{pq}} WHERE {aud}"),
            ("organizations", "linked/organizations", f"SELECT * FROM {{pq}} WHERE {aud}"),
            ("resolution", "answers/entity-resolution", f"SELECT * FROM {{pq}} WHERE {aud}"),
            ("judgements", "linked/entity-judgements", f"SELECT * FROM {{pq}} WHERE retracted_at IS NULL AND {aud}"),
            ("relationships", "answers/projected-relationships", f"SELECT * FROM {{pq}} WHERE {aud}"),
            ("witness_decisions", "answers/witness-appearance-decisions", f"SELECT * FROM {{pq}} WHERE {aud}"),
            ("lifecycle_events", "linked/entity-lifecycle-events", "SELECT * FROM {pq}"),
            ("redirects", "linked/entity-redirects", "SELECT * FROM {pq}"),
        ]
        for suffix, alias, sql_tmpl in view_defs:
            if alias not in self._verified.table_paths:
                continue
            vname = f"{prefix}{suffix}"
            con.execute(f"CREATE OR REPLACE VIEW {vname} AS {sql_tmpl.format(pq=self._pq(alias))}")
            registered.append(vname)

        # Audience-filtered identifiers & labels join through allowed entities
        if "linked/entity-identifiers" in self._verified.table_paths and "answers/entity-resolution" in self._verified.table_paths:
            vname = f"{prefix}identifiers"
            con.execute(
                f"""
                CREATE OR REPLACE VIEW {vname} AS
                SELECT i.entity_kind, i.source_system, i.source_identifier,
                       COALESCE(i.person_id, i.org_id) AS entity_id,
                       i.person_id, i.org_id, i.is_primary, i.valid_from, i.valid_through
                FROM {self._pq('linked/entity-identifiers')} i
                JOIN {self._pq('answers/entity-resolution')} r
                  ON COALESCE(i.person_id, i.org_id) = r.entity_id
                WHERE {self._audience_clause('r.audience', audience)}
                """
            )
            registered.append(vname)

        if "linked/entity-labels" in self._verified.table_paths and "answers/entity-resolution" in self._verified.table_paths:
            vname = f"{prefix}labels"
            con.execute(
                f"""
                CREATE OR REPLACE VIEW {vname} AS
                SELECT l.*
                FROM {self._pq('linked/entity-labels')} l
                JOIN {self._pq('answers/entity-resolution')} r ON l.entity_id = r.entity_id
                WHERE {self._audience_clause('r.audience', audience)}
                """
            )
            registered.append(vname)

        return registered

    def export_public_lookup_pack(self, output_dir: str | Path) -> dict[str, Any]:
        """Export a compact, strictly ``publishable``-only browser lookup pack.

        Produces sorted ZSTD Parquet files optimized for sub-50ms HTTP Range
        point lookups in static browser apps (SpicyGov Explorer & Congressional
        Tech) with zero new server and fail-closed post-export privacy
        assertions enforcing strict parity with ``spicyentities.publish_public``
        (only entities whose own ``linked/people`` or ``linked/organizations``
        row has ``audience = 'publishable'``, zero redirected/superseded
        internal IDs, and zero ``sec_person`` / ``sec_insider`` /
        ``sec_reporting_trust`` / quarantined entities or identifiers).
        """
        out = Path(output_dir).expanduser().resolve()
        out.mkdir(parents=True, exist_ok=True)

        entities_pq = out / "entities.parquet"
        identifiers_pq = out / "identifiers.parquet"
        witness_pq = out / "witness_decisions.parquet"
        manifest_path = out / "manifest.json"

        stage_tag = uuid4().hex
        staged_entities_pq = out / f".entities.parquet.{stage_tag}.tmp"
        staged_identifiers_pq = out / f".identifiers.parquet.{stage_tag}.tmp"
        staged_witness_pq = out / f".witness_decisions.parquet.{stage_tag}.tmp"
        staged_manifest_path = out / f".manifest.json.{stage_tag}.tmp"
        staged_files = (
            staged_entities_pq,
            staged_identifiers_pq,
            staged_witness_pq,
            staged_manifest_path,
        )

        def _table_columns(alias: str) -> set[str]:
            return {
                str(row[0])
                for row in self._con.execute(f"DESCRIBE SELECT * FROM {self._pq(alias)}").fetchall()
            }

        people_src = self._pq("linked/people")
        orgs_src = self._pq("linked/organizations")
        res_src = self._pq("answers/entity-resolution")
        ids_src = self._pq("linked/entity-identifiers")
        wit_src = self._pq("answers/witness-appearance-decisions")

        orgs_cols = _table_columns("linked/organizations")
        res_cols = _table_columns("answers/entity-resolution")
        ids_cols = _table_columns("linked/entity-identifiers")
        wit_cols = _table_columns("answers/witness-appearance-decisions")

        if "parent_org_id" in orgs_cols:
            orgs_sql = f"""
            WITH RECURSIVE pub_orgs_raw AS (
                SELECT org_id, canonical_name, org_kind, parent_org_id, state, country
                FROM {orgs_src}
                WHERE audience = 'publishable'
                  AND org_id IS NOT NULL
                  AND lower(COALESCE(org_kind, '')) NOT IN ('sec_reporting_trust')
                  AND lower(COALESCE(org_kind, '')) NOT LIKE 'quarantine%'
            ),
            pub_org_ids AS (
                SELECT org_id
                FROM pub_orgs_raw
                WHERE parent_org_id IS NULL
                UNION
                SELECT o.org_id
                FROM pub_orgs_raw o
                JOIN pub_org_ids p ON o.parent_org_id = p.org_id
            )
            SELECT o.org_id, 'organization' AS entity_kind, o.canonical_name, o.org_kind, o.state, o.country
            FROM pub_orgs_raw o
            JOIN pub_org_ids p ON p.org_id = o.org_id
            """
        else:
            orgs_sql = f"""
            SELECT org_id, 'organization' AS entity_kind, canonical_name, org_kind, state, country
            FROM {orgs_src}
            WHERE audience = 'publishable'
              AND org_id IS NOT NULL
              AND lower(COALESCE(org_kind, '')) NOT IN ('sec_reporting_trust')
              AND lower(COALESCE(org_kind, '')) NOT LIKE 'quarantine%'
            """

        ws_re = r"\s+"
        bad_succ_union = ""
        if "successor_entity_ids" in res_cols:
            bad_succ_union = f"""
                UNION
                SELECT r.entity_id, t.tok
                FROM {res_src} r,
                     LATERAL unnest(regexp_split_to_array(trim(CAST(r.successor_entity_ids AS VARCHAR)), '{ws_re}')) AS t(tok)
                WHERE r.audience = 'publishable'
                  AND r.successor_entity_ids IS NOT NULL
                  AND trim(CAST(r.successor_entity_ids AS VARCHAR)) <> ''
                  AND t.tok <> ''"""

        ids_aud_clause = "AND i.audience = 'publishable'" if "audience" in ids_cols else ""
        forbidden_tsv_re = r"(?i)(^|\n)(sec_person|sec_insider|sec_reporting_trust|quarantine[^\t]*)\t"

        wit_extra_joins_parts: list[str] = []
        wit_extra_where_parts: list[str] = []
        if "entity_id" in wit_cols:
            wit_extra_joins_parts.append("LEFT JOIN _pub_exp_res wd_ent ON wd_ent.entity_id = wd.entity_id")
            wit_extra_where_parts.append(
                "AND (wd.entity_id IS NULL OR (wd_ent.entity_id IS NOT NULL AND wd_ent.entity_kind = 'person'))"
            )
        if "person_id" in wit_cols:
            wit_extra_joins_parts.append("LEFT JOIN _pub_exp_res wd_per ON wd_per.entity_id = wd.person_id")
            wit_extra_where_parts.append(
                "AND (wd.person_id IS NULL OR (wd_per.entity_id IS NOT NULL AND wd_per.entity_kind = 'person'))"
            )
        wit_extra_joins = "\n".join(wit_extra_joins_parts)
        wit_extra_where = "\n".join(wit_extra_where_parts)

        temp_tables = (
            "_pub_exp_people",
            "_pub_exp_orgs",
            "_pub_exp_spine",
            "_pub_exp_bad_succ",
            "_pub_exp_res",
            "_pub_exp_ids",
            "_pub_exp_pub_wit",
            "_pub_exp_pub_lob",
        )

        def _write_indexed_parquet(sql: str, dest: Path, row_group_size: int = 16384) -> None:
            tbl = self._con.execute(sql).to_arrow_table()
            write_table(
                tbl,
                dest,
                compression="zstd",
                row_group_size=row_group_size,
            )

        def _audit_count(sql: str) -> int:
            row = self._con.execute(sql).fetchone()
            return int(row[0]) if row is not None else 0

        try:
            # Materialize authoritative publishable spine & resolution tables once (hash-joined
            # throughout, matching spicyentities.publish_public): every exported entity must have
            # its OWN publishable row in linked/people or linked/organizations (never
            # internal_evidence_only redirected/rekinded IDs whose answers/entity-resolution row
            # inherited audience='publishable' from a survivor).
            self._con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE _pub_exp_people AS
                SELECT person_id, 'person' AS entity_kind, canonical_name, primary_role, birth_year
                FROM {people_src}
                WHERE audience = 'publishable'
                  AND person_id IS NOT NULL
                  AND lower(COALESCE(primary_role, '')) NOT IN ('sec_insider')
                  AND lower(COALESCE(primary_role, '')) NOT LIKE 'quarantine%'
                """
            )
            self._con.execute(f"CREATE OR REPLACE TEMP TABLE _pub_exp_orgs AS {orgs_sql}")
            self._con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _pub_exp_spine AS
                SELECT person_id AS entity_id, 'person' AS entity_kind FROM _pub_exp_people
                UNION ALL
                SELECT org_id AS entity_id, 'organization' AS entity_kind FROM _pub_exp_orgs
                """
            )
            self._con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE _pub_exp_bad_succ AS
                WITH toks AS (
                    SELECT r.entity_id, t.tok
                    FROM {res_src} r,
                         LATERAL unnest(regexp_split_to_array(trim(CAST(r.current_successor_entity_ids AS VARCHAR)), '{ws_re}')) AS t(tok)
                    WHERE r.audience = 'publishable'
                      AND r.current_successor_entity_ids IS NOT NULL
                      AND trim(CAST(r.current_successor_entity_ids AS VARCHAR)) <> ''
                      AND t.tok <> ''{bad_succ_union}
                )
                SELECT DISTINCT toks.entity_id
                FROM toks
                LEFT JOIN _pub_exp_spine s ON s.entity_id = toks.tok
                WHERE s.entity_id IS NULL
                """
            )
            self._con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE _pub_exp_res AS
                SELECT r.entity_id, r.entity_kind, r.status, r.resolution_status,
                       r.current_entity_id, r.current_successor_entity_ids
                FROM {res_src} r
                JOIN _pub_exp_spine s
                  ON s.entity_id = r.entity_id
                 AND s.entity_kind = r.entity_kind
                LEFT JOIN _pub_exp_spine cur ON cur.entity_id = r.current_entity_id
                LEFT JOIN _pub_exp_bad_succ bs ON bs.entity_id = r.entity_id
                WHERE r.audience = 'publishable'
                  AND (r.current_entity_id IS NULL OR cur.entity_id IS NOT NULL)
                  AND bs.entity_id IS NULL
                """
            )
            self._con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE _pub_exp_ids AS
                SELECT i.source_system,
                       i.source_identifier,
                       i.entity_kind,
                       COALESCE(i.person_id, i.org_id) AS entity_id,
                       i.is_primary,
                       i.valid_from,
                       i.valid_through
                FROM {ids_src} i
                JOIN _pub_exp_res r
                  ON COALESCE(i.person_id, i.org_id) = r.entity_id
                 AND i.entity_kind = r.entity_kind
                LEFT JOIN _pub_exp_people p ON p.person_id = i.person_id
                LEFT JOIN _pub_exp_orgs o ON o.org_id = i.org_id
                WHERE (i.person_id IS NOT NULL OR i.org_id IS NOT NULL)
                  AND (i.person_id IS NULL OR p.person_id IS NOT NULL)
                  AND (i.org_id IS NULL OR o.org_id IS NOT NULL)
                  AND i.source_system IS NOT NULL
                  AND i.source_identifier IS NOT NULL
                  AND lower(i.source_system) NOT IN ('sec_person', 'sec_insider', 'sec_reporting_trust')
                  AND lower(i.source_system) NOT LIKE 'quarantine%'
                  {ids_aud_clause}
                """
            )
            self._con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _pub_exp_pub_wit AS
                SELECT DISTINCT source_identifier AS witness_key
                FROM _pub_exp_ids
                WHERE entity_kind = 'person'
                  AND source_system = 'ct_witness_appearance'
                """
            )
            self._con.execute(
                """
                CREATE OR REPLACE TEMP TABLE _pub_exp_pub_lob AS
                SELECT DISTINCT source_identifier AS lda_lobbyist_id
                FROM _pub_exp_ids
                WHERE entity_kind = 'person'
                  AND source_system = 'lda_lobbyist'
                """
            )

            # 1. Stage public entities table (sorted by entity_id with embedded cross-system
            #    identifiers_tsv and Parquet ColumnIndex/OffsetIndex so full entity dossiers
            #    need zero reverse scans)
            _write_indexed_parquet(
                """
                WITH id_agg AS (
                    SELECT entity_id,
                           entity_kind,
                           COUNT(*)::INTEGER AS identifier_count,
                           array_to_string(
                               list_sort(
                                   list(
                                       source_system || '\t' || source_identifier || '\t' || CASE WHEN COALESCE(is_primary, FALSE) THEN '1' ELSE '0' END
                                   )
                               ),
                               '\n'
                           ) AS identifiers_tsv
                    FROM _pub_exp_ids
                    GROUP BY 1, 2
                )
                SELECT r.entity_id,
                       r.entity_kind,
                       COALESCE(p.canonical_name, o.canonical_name) AS canonical_name,
                       COALESCE(p.primary_role, o.org_kind) AS kind_detail,
                       r.status,
                       r.resolution_status,
                       r.current_entity_id,
                       r.current_successor_entity_ids,
                       o.state,
                       o.country,
                       p.birth_year,
                       COALESCE(c.identifier_count, 0) AS identifier_count,
                       COALESCE(c.identifiers_tsv, '') AS identifiers_tsv
                FROM _pub_exp_res r
                LEFT JOIN _pub_exp_people p ON p.person_id = r.entity_id AND p.entity_kind = r.entity_kind
                LEFT JOIN _pub_exp_orgs o ON o.org_id = r.entity_id AND o.entity_kind = r.entity_kind
                LEFT JOIN id_agg c ON c.entity_id = r.entity_id AND c.entity_kind = r.entity_kind
                ORDER BY r.entity_id
                """,
                staged_entities_pq,
                row_group_size=16384,
            )

            # 2. Stage public identifiers table (sorted by source_system, source_identifier)
            _write_indexed_parquet(
                """
                SELECT source_system,
                       source_identifier,
                       entity_kind,
                       entity_id,
                       is_primary,
                       CAST(valid_from AS VARCHAR) AS valid_from,
                       CAST(valid_through AS VARCHAR) AS valid_through
                FROM _pub_exp_ids
                ORDER BY source_system, source_identifier, entity_id
                """,
                staged_identifiers_pq,
                row_group_size=16384,
            )

            # 3. Stage public witness appearance decisions (strict positive allowlists matching publish_public)
            _write_indexed_parquet(
                f"""
                SELECT wd.witness_key, wd.lda_lobbyist_id, wd.decision, wd.rule,
                       wd.meeting_event_id, wd.chamber, wd.ct_person_key_display,
                       wd.disposition, wd.ruling, CAST(wd.as_of AS VARCHAR) AS as_of
                FROM {wit_src} wd
                JOIN _pub_exp_pub_wit pw ON pw.witness_key = wd.witness_key
                LEFT JOIN _pub_exp_pub_lob pl ON pl.lda_lobbyist_id = wd.lda_lobbyist_id
                {wit_extra_joins}
                WHERE wd.audience = 'publishable'
                  AND wd.decision = 'accepted'
                  AND wd.witness_key IS NOT NULL
                  AND (wd.lda_lobbyist_id IS NULL OR pl.lda_lobbyist_id IS NOT NULL)
                  {wit_extra_where}
                ORDER BY wd.witness_key, wd.lda_lobbyist_id
                """,
                staged_witness_pq,
                row_group_size=8192,
            )

            # Post-export fail-closed privacy audit: re-read staged Parquet files BEFORE atomic
            # publish and assert strict spine-audience parity (zero internal/redirected/rekinded
            # entities, zero sec_person/sec_insider/sec_reporting_trust/quarantined entities or
            # identifiers, zero dangling entity references, and strictly accepted witness
            # decisions verified positively against exported publishable identifiers).
            ent_out = f"read_parquet('{_escape_sql_path(staged_entities_pq)}')"
            ids_out = f"read_parquet('{_escape_sql_path(staged_identifiers_pq)}')"
            wit_out = f"read_parquet('{_escape_sql_path(staged_witness_pq)}')"

            leaked_entities = _audit_count(
                f"""
                SELECT COUNT(*)
                FROM {ent_out} e
                LEFT JOIN _pub_exp_spine s
                  ON s.entity_id = e.entity_id
                 AND s.entity_kind = e.entity_kind
                LEFT JOIN _pub_exp_spine cur ON cur.entity_id = e.current_entity_id
                LEFT JOIN {res_src} r
                  ON r.entity_id = e.entity_id
                 AND r.entity_kind = e.entity_kind
                WHERE e.entity_id IS NULL
                   OR e.entity_kind IS NULL
                   OR s.entity_id IS NULL
                   OR r.entity_id IS NULL
                   OR r.audience IS DISTINCT FROM 'publishable'
                   OR lower(COALESCE(e.kind_detail, '')) IN ('sec_insider', 'sec_reporting_trust')
                   OR lower(COALESCE(e.kind_detail, '')) LIKE 'quarantine%'
                   OR (e.current_entity_id IS NOT NULL AND cur.entity_id IS NULL)
                   OR regexp_matches(COALESCE(e.identifiers_tsv, ''), '{forbidden_tsv_re}')
                """
            )
            if leaked_entities != 0:
                raise SpicyEntitiesCatalogError(
                    f"Privacy violation: {leaked_entities} non-publishable or forbidden entities in public pack"
                )

            leaked_succ = _audit_count(
                f"""
                WITH non_empty AS (
                    SELECT current_successor_entity_ids
                    FROM {ent_out}
                    WHERE current_successor_entity_ids IS NOT NULL
                      AND trim(CAST(current_successor_entity_ids AS VARCHAR)) <> ''
                ),
                toks AS (
                    SELECT t.tok
                    FROM non_empty e,
                         LATERAL unnest(regexp_split_to_array(trim(CAST(e.current_successor_entity_ids AS VARCHAR)), '{ws_re}')) AS t(tok)
                    WHERE t.tok <> ''
                )
                SELECT COUNT(*)
                FROM toks
                LEFT JOIN _pub_exp_spine s ON s.entity_id = toks.tok
                WHERE s.entity_id IS NULL
                """
            )
            if leaked_succ != 0:
                raise SpicyEntitiesCatalogError(
                    f"Privacy violation: {leaked_succ} non-publishable successor entity references in public pack"
                )

            leaked_ids = _audit_count(
                f"""
                SELECT COUNT(*)
                FROM {ids_out} i
                LEFT JOIN _pub_exp_spine s
                  ON s.entity_id = i.entity_id
                 AND s.entity_kind = i.entity_kind
                LEFT JOIN {ent_out} e
                  ON e.entity_id = i.entity_id
                 AND e.entity_kind = i.entity_kind
                LEFT JOIN {res_src} r
                  ON r.entity_id = i.entity_id
                 AND r.entity_kind = i.entity_kind
                WHERE i.entity_id IS NULL
                   OR i.entity_kind IS NULL
                   OR i.source_system IS NULL
                   OR i.source_identifier IS NULL
                   OR s.entity_id IS NULL
                   OR e.entity_id IS NULL
                   OR r.entity_id IS NULL
                   OR r.audience IS DISTINCT FROM 'publishable'
                   OR lower(COALESCE(i.source_system, '')) IN ('sec_person', 'sec_insider', 'sec_reporting_trust')
                   OR lower(COALESCE(i.source_system, '')) LIKE 'quarantine%'
                """
            )
            if leaked_ids != 0:
                raise SpicyEntitiesCatalogError(
                    f"Privacy violation: {leaked_ids} non-publishable or forbidden identifiers in public pack"
                )

            leaked_witness = _audit_count(
                f"""
                WITH pub_wd AS (
                    SELECT DISTINCT wd.witness_key, wd.lda_lobbyist_id
                    FROM {wit_src} wd
                    {wit_extra_joins}
                    WHERE wd.audience = 'publishable'
                      AND wd.decision = 'accepted'
                      AND wd.witness_key IS NOT NULL
                      {wit_extra_where}
                ),
                out_wit AS (
                    SELECT DISTINCT source_identifier AS witness_key
                    FROM {ids_out}
                    WHERE entity_kind = 'person'
                      AND source_system = 'ct_witness_appearance'
                ),
                out_lob AS (
                    SELECT DISTINCT source_identifier AS lda_lobbyist_id
                    FROM {ids_out}
                    WHERE entity_kind = 'person'
                      AND source_system = 'lda_lobbyist'
                )
                SELECT COUNT(*)
                FROM {wit_out} w
                LEFT JOIN pub_wd pw
                  ON pw.witness_key = w.witness_key
                 AND pw.lda_lobbyist_id IS NOT DISTINCT FROM w.lda_lobbyist_id
                LEFT JOIN out_wit ow ON ow.witness_key = w.witness_key
                LEFT JOIN out_lob ol ON ol.lda_lobbyist_id = w.lda_lobbyist_id
                WHERE w.witness_key IS NULL
                   OR w.decision IS DISTINCT FROM 'accepted'
                   OR pw.witness_key IS NULL
                   OR ow.witness_key IS NULL
                   OR (w.lda_lobbyist_id IS NOT NULL AND ol.lda_lobbyist_id IS NULL)
                """
            )
            if leaked_witness != 0:
                raise SpicyEntitiesCatalogError(
                    f"Privacy violation: {leaked_witness} non-publishable witness decisions in public pack"
                )

            # All fail-closed privacy audits passed: atomically commit staged Parquets.
            os.replace(staged_entities_pq, entities_pq)
            os.replace(staged_identifiers_pq, identifiers_pq)
            os.replace(staged_witness_pq, witness_pq)

            def _file_meta(p: Path) -> dict[str, Any]:
                raw = p.read_bytes()
                pf = pq.ParquetFile(p)
                return {
                    "path": p.name,
                    "byteSize": len(raw),
                    "sha256": sha256(raw).hexdigest(),
                    "rows": pf.metadata.num_rows,
                    "rowGroups": pf.metadata.num_row_groups,
                }

            manifest = {
                "format": "spicyentities-public-lookup-pack/1",
                "audience": "publishable",
                "sourceCatalogId": CATALOG_URN,
                "sourceLockSha256": self.lock_sha256,
                "asOf": self.as_of,
                "indexing": {
                    "rowGroupStatistics": True,
                    "parquetPageIndex": True,
                    "rowGroupSize": 8192,
                    "entitiesSortedBy": ["entity_id"],
                    "identifiersSortedBy": ["source_system", "source_identifier", "entity_id"],
                    "witnessDecisionsSortedBy": ["witness_key", "lda_lobbyist_id"],
                    "embeddedCrossIdentifiers": True,
                },
                "files": {
                    "entities": _file_meta(entities_pq),
                    "identifiers": _file_meta(identifiers_pq),
                    "witness_decisions": _file_meta(witness_pq),
                },
                "schemes": SCHEME_METADATA,
                "schemeAliases": SCHEME_ALIASES,
            }
            staged_manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            os.replace(staged_manifest_path, manifest_path)
            return manifest
        finally:
            for staged_path in staged_files:
                staged_path.unlink(missing_ok=True)
            for tmp_name in reversed(temp_tables):
                self._con.execute(f"DROP TABLE IF EXISTS {tmp_name}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Digest-verified SpicyEntities catalog client")
    parser.add_argument("--catalog-dir", default=None, help="Compiled SpicyEntities catalog directory")
    parser.add_argument("--lock-sha256", default=None, help="Optional pinned catalog.lock.json SHA-256")
    parser.add_argument("--audience", default="publishable", choices=("publishable", "local"))
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_res = sub.add_parser("resolve", help="Resolve a native identifier")
    p_res.add_argument("system")
    p_res.add_argument("identifier")
    p_res.add_argument("--kind", default=None, choices=("person", "organization"))

    p_dos = sub.add_parser("dossier", help="Fetch full entity dossier by entity_id")
    p_dos.add_argument("entity_id")

    p_srch = sub.add_parser("search", help="Search entities by name or identifier")
    p_srch.add_argument("query")
    p_srch.add_argument("--kind", default=None, choices=("person", "organization"))
    p_srch.add_argument("--limit", type=int, default=20)

    p_wit = sub.add_parser("witness", help="Query witness<->lobbyist decisions (REF-085)")
    p_wit.add_argument("--witness-key", default=None)
    p_wit.add_argument("--lda-lobbyist-id", default=None)
    p_wit.add_argument("--limit", type=int, default=25)

    p_exp = sub.add_parser("export-public", help="Export compact publishable-only browser lookup pack")
    p_exp.add_argument("--output", required=True)

    args = parser.parse_args(argv)
    cat = SpicyEntitiesCatalog.open(args.catalog_dir, expected_lock_sha256=args.lock_sha256)

    if args.cmd == "resolve":
        out = cat.resolve_identifier(args.system, args.identifier, entity_kind=args.kind, audience=args.audience)
    elif args.cmd == "dossier":
        out = cat.entity_dossier(args.entity_id, audience=args.audience)
    elif args.cmd == "search":
        out = cat.search_entities(args.query, entity_kind=args.kind, audience=args.audience, limit=args.limit)
    elif args.cmd == "witness":
        out = cat.resolve_witness_lobbyist(
            witness_key=args.witness_key, lda_lobbyist_id=args.lda_lobbyist_id,
            audience=args.audience, limit=args.limit,
        )
    elif args.cmd == "export-public":
        out = cat.export_public_lookup_pack(args.output)
    else:
        raise ValueError(args.cmd)

    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
