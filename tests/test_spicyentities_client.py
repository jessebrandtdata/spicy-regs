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


def test_export_public_lookup_pack_excludes_redirected_internal_person_and_sec_person(tmp_path: Path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.spicyentities_client import CATALOG_URN, VerifiedCatalog

    src_dir = tmp_path / "catalog"
    src_dir.mkdir()
    res_pq = src_dir / "entity_resolution.parquet"
    people_pq = src_dir / "people.parquet"
    orgs_pq = src_dir / "organizations.parquet"
    ids_pq = src_dir / "entity_identifiers.parquet"
    wit_pq = src_dir / "witness_decisions.parquet"

    # Mirrors the live seed-v34 privacy parity edge case:
    # - person:internal_rekinded (sec_insider, internal_evidence_only) redirects to org:pub_survivor
    #   and its answers/entity-resolution row inherits audience='publishable' from the survivor.
    # - person:internal_merged_wit (hearing_witness, internal_evidence_only) redirects to
    #   person:pub_witness and also carries audience='publishable' in answers/entity-resolution.
    # - org:child_of_internal has audience='publishable' but parent_org_id pointing to internal org.
    pq.write_table(
        pa.table(
            {
                "entity_id": [
                    "org:pub_survivor",
                    "person:pub_witness",
                    "person:internal_rekinded",
                    "person:internal_merged_wit",
                    "org:internal_trust",
                    "org:child_of_internal",
                ],
                "entity_kind": [
                    "organization",
                    "person",
                    "person",
                    "person",
                    "organization",
                    "organization",
                ],
                "status": ["active", "active", "rekinded", "merged", "active", "active"],
                "resolution_status": [
                    "current",
                    "current",
                    "redirected",
                    "redirected",
                    "current",
                    "current",
                ],
                "current_entity_id": [
                    "org:pub_survivor",
                    "person:pub_witness",
                    "org:pub_survivor",
                    "person:pub_witness",
                    "org:internal_trust",
                    "org:child_of_internal",
                ],
                "current_successor_entity_ids": [None, None, None, None, None, None],
                "audience": [
                    "publishable",
                    "publishable",
                    "publishable",  # inherited from publishable survivor!
                    "publishable",  # inherited from publishable survivor!
                    "internal_evidence_only",
                    "publishable",
                ],
            }
        ),
        res_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": [
                    "person:pub_witness",
                    "person:internal_rekinded",
                    "person:internal_merged_wit",
                ],
                "canonical_name": ["Jane Public", "Private Insider", "Merged Witness"],
                "primary_role": ["hearing_witness", "sec_insider", "hearing_witness"],
                "birth_year": [1975, None, None],
                "audience": ["publishable", "internal_evidence_only", "internal_evidence_only"],
            }
        ),
        people_pq,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:pub_survivor", "org:internal_trust", "org:child_of_internal"],
                "canonical_name": ["Acme Holdings Inc", "Private Family Trust", "Child Of Trust"],
                "org_kind": ["sec_registrant", "sec_reporting_trust", "sam_registrant"],
                "parent_org_id": [None, None, "org:internal_trust"],
                "state": ["DE", "NY", "NY"],
                "country": ["US", "US", "US"],
                "audience": ["publishable", "internal_evidence_only", "publishable"],
            }
        ),
        orgs_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": [
                    None,
                    "person:pub_witness",
                    "person:pub_witness",
                    "person:internal_rekinded",
                    "person:internal_merged_wit",
                    None,
                ],
                "org_id": [
                    "org:pub_survivor",
                    None,
                    None,
                    None,
                    None,
                    "org:internal_trust",
                ],
                "entity_kind": [
                    "organization",
                    "person",
                    "person",
                    "person",
                    "person",
                    "organization",
                ],
                "source_system": [
                    "sec",
                    "ct_witness_appearance",
                    "lda_lobbyist",
                    "sec_person",
                    "ct_witness_appearance",
                    "sec",
                ],
                "source_identifier": [
                    "0000320193",
                    "wit:pub1",
                    "lob:pub1",
                    "0009999999",
                    "wit:internal_merged",
                    "0008888888",
                ],
                "is_primary": [True, True, False, True, True, True],
                "valid_from": ["2020-01-01"] * 6,
                "valid_through": [None, None, None, "2026-12-05", None, None],
            }
        ),
        ids_pq,
    )
    pq.write_table(
        pa.table(
            {
                "witness_key": ["wit:pub1", "wit:internal_merged", "wit:internal_only"],
                "lda_lobbyist_id": ["lob:pub1", "lob:pub1", "lob:pub1"],
                "decision": ["accepted", "accepted", "accepted"],
                "rule": ["ratified", "ratified", "ratified"],
                "meeting_event_id": ["evt:1", "evt:2", "evt:3"],
                "chamber": ["senate", "senate", "house"],
                "ct_person_key_display": ["Jane Public", "Merged Witness", "Internal Witness"],
                "disposition": ["accepted", "accepted", "accepted"],
                "ruling": ["publish", "publish", "internal"],
                "as_of": ["2026-12-07"] * 3,
                "audience": ["publishable", "publishable", "internal_evidence_only"],
            }
        ),
        wit_pq,
    )

    cat = SpicyEntitiesCatalog(
        VerifiedCatalog(
            directory=src_dir,
            lock_sha256="b" * 64,
            catalog_id=CATALOG_URN,
            as_of="2026-12-07",
            table_paths={
                "answers/entity-resolution": res_pq,
                "linked/people": people_pq,
                "linked/organizations": orgs_pq,
                "linked/entity-identifiers": ids_pq,
                "answers/witness-appearance-decisions": wit_pq,
            },
        )
    )

    pack_dir = tmp_path / "public-pack"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["files"]["entities"]["rows"] == 2
    assert manifest["files"]["identifiers"]["rows"] == 3
    assert manifest["files"]["witness_decisions"]["rows"] == 1

    ent_tbl = pq.read_table(pack_dir / "entities.parquet")
    exported_entity_ids = set(ent_tbl["entity_id"].to_pylist())
    assert exported_entity_ids == {"org:pub_survivor", "person:pub_witness"}
    assert "person:internal_rekinded" not in exported_entity_ids
    assert "person:internal_merged_wit" not in exported_entity_ids
    assert "org:internal_trust" not in exported_entity_ids
    assert "org:child_of_internal" not in exported_entity_ids
    assert all("sec_person" not in tsv for tsv in ent_tbl["identifiers_tsv"].to_pylist())

    id_tbl = pq.read_table(pack_dir / "identifiers.parquet")
    exported_id_pairs = set(
        zip(
            id_tbl["source_system"].to_pylist(),
            id_tbl["source_identifier"].to_pylist(),
            id_tbl["entity_id"].to_pylist(),
            strict=True,
        )
    )
    assert exported_id_pairs == {
        ("sec", "0000320193", "org:pub_survivor"),
        ("ct_witness_appearance", "wit:pub1", "person:pub_witness"),
        ("lda_lobbyist", "lob:pub1", "person:pub_witness"),
    }
    assert "sec_person" not in set(id_tbl["source_system"].to_pylist())

    wit_tbl = pq.read_table(pack_dir / "witness_decisions.parquet")
    assert wit_tbl["witness_key"].to_pylist() == ["wit:pub1"]


def test_export_public_lookup_pack_strict_witness_allowlist_successors_and_atomic_audit_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs import spicyentities_client
    from spicy_regs.spicyentities_client import CATALOG_URN, VerifiedCatalog

    src_dir = tmp_path / "catalog"
    src_dir.mkdir()
    res_pq = src_dir / "entity_resolution.parquet"
    people_pq = src_dir / "people.parquet"
    orgs_pq = src_dir / "organizations.parquet"
    ids_pq = src_dir / "entity_identifiers.parquet"
    wit_pq = src_dir / "witness_decisions.parquet"

    # Entities:
    # - org:pub_succ_ok: publishable org whose current_successor_entity_ids contains ONLY publishable org:pub_target -> KEPT
    # - org:pub_succ_bad: publishable org whose current_successor_entity_ids contains internal org:internal_target -> EXCLUDED
    # - org:pub_target: publishable org -> KEPT
    # - org:internal_target: internal_evidence_only org -> EXCLUDED
    # - person:pub_wit: publishable person with ct_witness_appearance + lda_lobbyist -> KEPT
    # - person:internal_wit: internal_evidence_only person -> EXCLUDED
    pq.write_table(
        pa.table(
            {
                "entity_id": [
                    "org:pub_succ_ok",
                    "org:pub_succ_bad",
                    "org:pub_target",
                    "org:internal_target",
                    "person:pub_wit",
                    "person:internal_wit",
                ],
                "entity_kind": [
                    "organization",
                    "organization",
                    "organization",
                    "organization",
                    "person",
                    "person",
                ],
                "status": ["active", "active", "active", "active", "active", "active"],
                "resolution_status": ["current"] * 6,
                "current_entity_id": [
                    "org:pub_succ_ok",
                    "org:pub_succ_bad",
                    "org:pub_target",
                    "org:internal_target",
                    "person:pub_wit",
                    "person:internal_wit",
                ],
                "current_successor_entity_ids": [
                    "org:pub_target",
                    "org:pub_target org:internal_target",
                    None,
                    None,
                    None,
                    None,
                ],
                "audience": [
                    "publishable",
                    "publishable",
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                    "internal_evidence_only",
                ],
            }
        ),
        res_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:pub_wit", "person:internal_wit"],
                "canonical_name": ["Alice Witness", "Bob Internal"],
                "primary_role": ["hearing_witness", "hearing_witness"],
                "birth_year": [1980, None],
                "audience": ["publishable", "internal_evidence_only"],
            }
        ),
        people_pq,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:pub_succ_ok", "org:pub_succ_bad", "org:pub_target", "org:internal_target"],
                "canonical_name": ["Agency OK", "Agency Bad", "Agency Target", "Internal Org"],
                "org_kind": ["federal_agency", "federal_agency", "federal_agency", "sec_reporting_trust"],
                "parent_org_id": [None, None, None, None],
                "state": ["DC", "DC", "DC", "NY"],
                "country": ["US", "US", "US", "US"],
                "audience": ["publishable", "publishable", "publishable", "internal_evidence_only"],
            }
        ),
        orgs_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:pub_wit", "person:pub_wit", None, None],
                "org_id": [None, None, "org:pub_target", "org:pub_succ_ok"],
                "entity_kind": ["person", "person", "organization", "organization"],
                "source_system": ["ct_witness_appearance", "lda_lobbyist", "federal_agencies", None],
                "source_identifier": ["wit:pub_ok", "lob:pub_ok", "agency-target", "ignored-null-sys"],
                "is_primary": [True, False, True, False],
                "valid_from": ["2020-01-01"] * 4,
                "valid_through": [None] * 4,
            }
        ),
        ids_pq,
    )
    # Witness decisions exercising strict positive allowlists:
    # 1. accepted + pub witness_key + pub lobbyist_id + pub person_id -> KEPT
    # 2. accepted + pub witness_key + NULL lobbyist_id + pub person_id -> KEPT
    # 3. decision='pending' -> EXCLUDED
    # 4. decision=None -> EXCLUDED
    # 5. accepted + orphan witness_key (not in publishable ct_witness_appearance) -> EXCLUDED
    # 6. accepted + pub witness_key + orphan lda_lobbyist_id -> EXCLUDED
    # 7. accepted + pub witness_key + internal person_id -> EXCLUDED
    pq.write_table(
        pa.table(
            {
                "witness_key": [
                    "wit:pub_ok",
                    "wit:pub_ok",
                    "wit:pub_ok",
                    "wit:pub_ok",
                    "wit:orphan_never_indexed",
                    "wit:pub_ok",
                    "wit:pub_ok",
                ],
                "lda_lobbyist_id": [
                    "lob:pub_ok",
                    None,
                    "lob:pub_ok",
                    "lob:pub_ok",
                    "lob:pub_ok",
                    "lob:orphan_never_indexed",
                    "lob:pub_ok",
                ],
                "person_id": [
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:internal_wit",
                ],
                "decision": ["accepted", "accepted", "pending", None, "accepted", "accepted", "accepted"],
                "rule": ["r"] * 7,
                "meeting_event_id": [f"evt:{i}" for i in range(7)],
                "chamber": ["senate"] * 7,
                "ct_person_key_display": ["Alice Witness"] * 7,
                "disposition": ["accepted"] * 7,
                "ruling": ["publish"] * 7,
                "as_of": ["2026-12-07"] * 7,
                "audience": ["publishable"] * 7,
            }
        ),
        wit_pq,
    )

    cat = SpicyEntitiesCatalog(
        VerifiedCatalog(
            directory=src_dir,
            lock_sha256="c" * 64,
            catalog_id=CATALOG_URN,
            as_of="2026-12-07",
            table_paths={
                "answers/entity-resolution": res_pq,
                "linked/people": people_pq,
                "linked/organizations": orgs_pq,
                "linked/entity-identifiers": ids_pq,
                "answers/witness-appearance-decisions": wit_pq,
            },
        )
    )

    pack_dir = tmp_path / "pack-ok"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["files"]["entities"]["rows"] == 3
    assert manifest["files"]["identifiers"]["rows"] == 3
    assert manifest["files"]["witness_decisions"]["rows"] == 2
    assert not list(pack_dir.glob("*.tmp"))

    exported_entities = set(pq.read_table(pack_dir / "entities.parquet")["entity_id"].to_pylist())
    assert exported_entities == {"org:pub_succ_ok", "org:pub_target", "person:pub_wit"}
    assert "org:pub_succ_bad" not in exported_entities

    wit_tbl = pq.read_table(pack_dir / "witness_decisions.parquet")
    exported_wit = list(
        zip(
            wit_tbl["witness_key"].to_pylist(),
            wit_tbl["lda_lobbyist_id"].to_pylist(),
            wit_tbl["decision"].to_pylist(),
            strict=True,
        )
    )
    assert exported_wit == [
        ("wit:pub_ok", "lob:pub_ok", "accepted"),
        ("wit:pub_ok", None, "accepted"),
    ]

    # Audit failure rollback check: poison the staged entities Parquet during write_table and
    # assert export_public_lookup_pack fails closed with ZERO final Parquet, ZERO .tmp, and ZERO manifest.json!
    orig_write_table = spicyentities_client.write_table

    def _poisoning_write_table(table: pa.Table, where: Path, **kwargs: Any) -> None:
        if where.name.startswith(".entities.parquet."):
            poison = pa.table(
                {
                    "entity_id": ["person:internal_wit"],
                    "entity_kind": ["person"],
                    "canonical_name": ["Bob Internal"],
                    "kind_detail": ["sec_insider"],
                    "status": ["active"],
                    "resolution_status": ["current"],
                    "current_entity_id": ["person:internal_wit"],
                    "current_successor_entity_ids": [None],
                    "state": [None],
                    "country": [None],
                    "birth_year": [None],
                    "identifier_count": pa.array([0], type=pa.int32()),
                    "identifiers_tsv": ["sec_person\t0009999999\t1"],
                },
                schema=table.schema,
            )
            table = pa.concat_tables([table, poison])
        orig_write_table(table, where, **kwargs)

    monkeypatch.setattr(spicyentities_client, "write_table", _poisoning_write_table)
    fail_dir = tmp_path / "pack-fail"
    with pytest.raises(SpicyEntitiesCatalogError, match="Privacy violation"):
        cat.export_public_lookup_pack(fail_dir)
    assert list(fail_dir.iterdir()) == []
