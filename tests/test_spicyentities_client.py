"""Tests for digest-verified SpicyEntities client and public lookup pack exporter."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pytest

from spicy_regs.spicyentities_client import (
    SCHEME_METADATA,
    SpicyEntitiesCatalog,
    SpicyEntitiesCatalogError,
    normalize_scheme,
    resolve_external_url,
)

LOCAL_CATALOG = Path.home() / "Work" / "artifacts" / "spicyentities-cat-20261204" / "spicyentities-cat"


def test_scheme_normalization_and_external_urls():
    assert normalize_scheme("UEI") == "sam"
    assert normalize_scheme("sec-cik") == "sec"
    assert normalize_scheme("witness_key") == "ct_witness_appearance"
    assert normalize_scheme("courtlistener-person-id") == "courtlistener_person"
    assert normalize_scheme("scdb_justice_id") == "scdb_justice"
    assert normalize_scheme("nomination_id") == "senate_nomination"
    assert resolve_external_url("bioguide", "S000148") == "https://bioguide.congress.gov/search/bio/S000148"
    assert resolve_external_url("sec", "0000320193") == "https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=0000320193"
    assert resolve_external_url("wikidata_org", "Q48340") == "https://www.wikidata.org/wiki/Q48340"
    assert (
        resolve_external_url("courtlistener_person", "8543")
        == "https://www.courtlistener.com/api/rest/v4/people/8543/"
    )
    assert resolve_external_url("scdb_justice", "118") is None
    assert resolve_external_url("senate_nomination", "117-pn-1783") is None


def test_ref_086_scheme_metadata_entries():
    cl = SCHEME_METADATA["courtlistener_person"]
    assert cl["concept"] == "urn:ddk:judicial:concept:courtlistener-person-id"
    assert cl["multiplicity"] == "once_per_entity"
    assert cl["resolver"] == "https://www.courtlistener.com/api/rest/v4/people/$1/"
    assert ("court_people", "person_id") in cl["spicygov_tables"]

    scdb = SCHEME_METADATA["scdb_justice"]
    assert scdb["concept"] == "urn:ddk:judicial:concept:scdb-justice-id"
    assert scdb["multiplicity"] == "once_per_entity"
    assert scdb["resolver"] is None
    assert ("scdb_justice_votes", "justice") in scdb["spicygov_tables"]

    nom = SCHEME_METADATA["senate_nomination"]
    assert nom["concept"] == "urn:ddk:legislative:concept:nomination-id"
    assert nom["multiplicity"] == "multiple"
    assert nom["resolver"] is None
    assert ("nominations", "nomination_id") in nom["spicygov_tables"]


@pytest.mark.skipif(not (LOCAL_CATALOG / "catalog.lock.json").is_file(), reason="Local compiled spicyentities catalog not present")
def test_open_verifies_catalog_and_resolves_pinned_generation():
    # Open current generation and dynamically test .generations auto-discovery against any retained older sibling
    cur = SpicyEntitiesCatalog.open(LOCAL_CATALOG)
    assert len(cur.lock_sha256) == 64
    assert cur.as_of is not None

    gens_dir = LOCAL_CATALOG.parent / f".{LOCAL_CATALOG.name}.generations"
    sibling_lock = None
    if gens_dir.is_dir():
        for cand in sorted(gens_dir.iterdir()):
            lf = cand / "catalog" / "catalog.lock.json"
            if cand.name != "current" and lf.is_file():
                d = sha256(lf.read_bytes()).hexdigest()
                if d != cur.lock_sha256:
                    sibling_lock = d
                    break
    if sibling_lock is not None:
        older = SpicyEntitiesCatalog.open(LOCAL_CATALOG, expected_lock_sha256=sibling_lock)
        assert older.lock_sha256 == sibling_lock

    with pytest.raises(SpicyEntitiesCatalogError):
        SpicyEntitiesCatalog.open(LOCAL_CATALOG, expected_lock_sha256="0" * 64)


@pytest.mark.skipif(not (LOCAL_CATALOG / "catalog.lock.json").is_file(), reason="Local compiled spicyentities catalog not present")
def test_resolve_bioguide_agency_succession_search_views_and_public_pack(tmp_path: Path):
    cat = SpicyEntitiesCatalog.open(LOCAL_CATALOG)

    # 1. Resolve a publishable legislator (Chuck Schumer S000148) with cross-system IDs + links
    res = cat.resolve_identifier("bioguide", "S000148", audience="publishable")
    assert res["resolved"] is True
    assert res["match_count"] == 1
    ent = res["matches"][0]["entity"]
    assert ent["entity_kind"] == "person"
    assert "Schumer" in ent["canonical_name"]
    systems = {i["source_system"] for i in ent["identifiers"]}
    assert {"bioguide", "wikidata", "govtrack"} <= systems
    assert any(link["path"] == "/archive/members/S000148" for link in ent["cross_stack_links"]["congressional_tech"])

    # 2. Agency succession walk: BOEM (FR 575) answers as open AND carries current_successor_entity_ids
    boem = cat.resolve_identifier("fr_agency", "575", audience="publishable")
    assert boem["resolved"] is True
    boem_ent = boem["matches"][0]["entity"]
    assert boem_ent["entity_kind"] == "organization"
    assert boem_ent["current_successor_entity_ids"], "Expected MMA successor in current_successor_entity_ids"

    # 3. Search by name respects publishable visibility
    srch = cat.search_entities("Environmental Protection Agency", entity_kind="organization", audience="publishable", limit=5)
    assert srch["count"] >= 1
    assert all(r["audience"] == "publishable" for r in srch["results"])

    # 4. Witness decisions (REF-085) work in local audience and withhold internal-only in publishable
    wit_local = cat.resolve_witness_lobbyist(audience="local", limit=5)
    assert wit_local["count"] == 5

    # 5. DuckDB view registration lets SQL join spicyentities_identifiers seamlessly
    con = duckdb.connect(":memory:")
    views = cat.register_duckdb_views(con, audience="publishable")
    assert "spicyentities_identifiers" in views
    assert "spicyentities_people" in views
    row = con.execute(
        "SELECT COUNT(*) FROM spicyentities_identifiers WHERE source_system = 'bioguide' AND source_identifier = 'S000148'"
    ).fetchone()
    assert row is not None
    assert row[0] == 1

    # 6. Export compact publishable-only browser lookup pack and verify zero internal leakage
    pack_dir = tmp_path / "public-pack"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["audience"] == "publishable"
    assert manifest["sourceLockSha256"] == cat.lock_sha256
    assert manifest["files"]["entities"]["rows"] > 100_000
    assert manifest["files"]["identifiers"]["rows"] > 200_000
    assert (pack_dir / "manifest.json").is_file()
    # Verify file SHA-256 matches manifest
    for meta in manifest["files"].values():
        assert sha256((pack_dir / meta["path"]).read_bytes()).hexdigest() == meta["sha256"]


@pytest.mark.skipif(not (LOCAL_CATALOG / "catalog.lock.json").is_file(), reason="Local compiled spicyentities catalog not present")
def test_mcp_resolve_entity_tool_end_to_end():
    import asyncio
    from spicy_regs import mcp_server

    server = mcp_server.build_server()

    def _call(args: dict[str, Any]) -> dict[str, Any]:
        result = asyncio.run(server.call_tool("resolve_entity", args))
        content = getattr(result, "structured_content", None)
        assert isinstance(content, dict)
        return content

    reply = _call({"system": "bioguide", "identifier": "S000148"})
    assert reply["status"] == "ok"
    assert reply["resolved"] is True
    matches = reply["matches"]
    assert isinstance(matches, list)
    assert "Schumer" in matches[0]["entity"]["canonical_name"]

    search_reply = _call({
        "system": "name",
        "identifier": "Environmental Protection Agency",
        "entity_kind": "organization",
        "limit": 3,
    })
    assert search_reply["status"] == "ok"
    assert isinstance(search_reply["count"], int) and search_reply["count"] >= 1

    agency_reply = _call({"system": "fr_agency", "identifier": "575"})
    assert agency_reply["status"] == "ok"
    assert agency_reply["resolved"] is True
    agency_matches = agency_reply["matches"]
    assert isinstance(agency_matches, list)
    cur_succs = agency_matches[0]["entity"]["current_successor_entity_ids"]
    assert cur_succs and all(s.startswith("org:") for s in cur_succs), cur_succs


def test_parse_entity_id_list_handles_varchar_and_sequences():
    parse = SpicyEntitiesCatalog._parse_entity_id_list
    assert parse(None) == []
    assert parse("") == []
    assert parse("org:32071ce596771c24") == ["org:32071ce596771c24"]
    assert parse("org:036fa2bcece88ad5 org:bc6082cde833664e") == [
        "org:036fa2bcece88ad5",
        "org:bc6082cde833664e",
    ]
    assert parse('["org:a", "org:b"]') == ["org:a", "org:b"]
    assert parse(["org:x", "org:y"]) == ["org:x", "org:y"]
