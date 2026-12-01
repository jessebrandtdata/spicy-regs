"""Exact reviewed lookups through MCP need no source table connection."""

import asyncio
import json
import shutil

import pytest
from mcp.server.mcpserver.exceptions import ToolError
from spicy_regs import mcp_server, refspec_tools, vocabulary_mapping
from spicy_regs.ontology import agencies
from tests.test_mcp_server import _tool_data


def test_real_lookup_namespaces_and_temporal_abstention(monkeypatch):
    monkeypatch.setattr(mcp_server, "_get_connection", lambda: pytest.fail("Lookup opened source tables"))
    server = mcp_server.build_server()
    tool = next(t for t in asyncio.run(server.list_tools()) if t.name == "lookup_agency")
    assert set(tool.input_schema["required"]) == {"namespace", "identifier"}
    assert tool.input_schema["properties"]["identifier"]["maxLength"] == 256

    def lookup(namespace, identifier, **kw):
        return _tool_data(server, "lookup_agency", {"namespace": namespace, "identifier": identifier, **kw})

    assert lookup("regulations.gov:agency", "OPM")["candidates"][0]["org"] == "urn:ref:federal-register-agency:406"
    assert lookup("federal_register_agency", "406")["status"] == "reviewed_mapping"
    assert lookup("federal_register_agency", "406")["registry_evidence"]["organization"]["short_name"] == "OPM"
    assert lookup("regulations.gov:agency", "Office of Personnel Management")["status"] == "unmatched"
    assert lookup("regulations.gov:agency", "ARCTICGAS")["abstentions"]
    assert lookup("regulations.gov:agency", "OPM", on_date="1990-01-01")["status"] == "temporal_scope_unqualified"
    # View 1.5 reviewed alias lookup through MCP without opening source tables.
    blm = lookup("name", "Bureau of Land Management")
    assert blm["status"] == "reviewed_alias"
    assert blm["registry_evidence"]["organization"]["fr_id"] == 275
    assert blm["publication"]["schema_version"] == "1.5"
    # High-alias agency (DoD, 33 aliases) stays compact and well below REPLY_CHARS.
    dod = lookup("federal_register_agency", "103")
    assert len(dod["registry_evidence"]["aliases"]) == 33
    assert len(json.dumps(dod, separators=(",", ":"))) < mcp_server.REPLY_CHARS
    # Round 6 + View 1.5: another namespace is refused naming all three closed namespaces.
    with pytest.raises(ToolError, match="'regulations.gov:agency', 'federal_register_agency' or 'name'"):
        lookup("gao_topic", "OPM")
    with pytest.raises(ToolError):
        lookup("regulations.gov:agency", "OPM", on_date="2026-02-30")


@pytest.mark.parametrize(
    "filename",
    [
        "view-manifest.json",
        "tables/agency-projection-unresolved.parquet",
        "tables/agency-registry-events.parquet",
        "tables/agency-registry-bridges.parquet",
        "tables/agency-registry-non-emissions.parquet",
        "tables/agency-registry-aliases.parquet",
        "tables/agency-registry-organizations.parquet",
    ],
)
def test_registry_lookup_refuses_tampered_owner_artifacts(tmp_path, monkeypatch, filename):
    root = tmp_path / "registry"
    shutil.copytree(str(agencies.AGENCY_REGISTRY_VIEW_PATH), root)
    file = root / filename
    data = bytearray(file.read_bytes())
    data[len(data) // 2] ^= 1
    file.write_bytes(data)
    monkeypatch.setattr(agencies, "AGENCY_REGISTRY_VIEW_PATH", root)
    with pytest.raises(ValueError, match="differs|not RefSpec"):
        vocabulary_mapping.lookup_agency("federal_register_agency", "559")


@pytest.mark.parametrize(("name", "fr_id", "counterparts"), [
    ("National Endowment for the Arts", 588, {
        "urn:ref:ecfr-agency:national-endowment-for-the-arts",
        "urn:ref:federal-hierarchy-org:100241110",
        "urn:ref:federal-hierarchy-org:300000252",
        "urn:ref:opm-ehri-agency-subelement:AH01",
    }),
    ("Bureau of the Fiscal Service", 196, {
        "urn:ref:ecfr-agency:bureau-of-the-fiscal-service",
        "urn:ref:federal-hierarchy-org:100076578",
        "urn:ref:opm-ehri-agency-subelement:TRFD",
    }),
])
def test_view_15_bridges_match_reviewed_counterparts(name, fr_id, counterparts):
    reply = _tool_data(mcp_server.build_server(), "lookup_agency", {"namespace": "name", "identifier": name})
    evidence = reply["registry_evidence"]
    assert evidence["organization"]["fr_id"] == fr_id
    assert {bridge["object"] for bridge in evidence["bridges"]} == counterparts
    assert {bridge["relation"] for bridge in evidence["bridges"]} == {"https://refspec.org/ns/atlas/v3#sameEntityAs"}


@pytest.mark.parametrize(("namespace", "identifier"), [
    ("name", "Food and Nutrition Service"), ("federal_register_agency", "200"), ("regulations.gov:agency", "FNS"),
])
def test_dated_lineage_includes_events_on_the_effective_date(namespace, identifier):
    server = mcp_server.build_server()

    def lookup(**kwargs):
        return _tool_data(server, "lookup_agency", {"namespace": namespace, "identifier": identifier, **kwargs})

    assert lookup(as_of=None) == lookup()
    assert "lineage_as_of" not in lookup()["registry_evidence"]
    for requested, expected_id, name, code in [
        ("2024-01-01", 200, "Food and Nutrition Service", "FNS"),
        ("2026-06-23", 200, "Food and Nutrition Service", "FNS"),
        ("2026-06-24", 625, "Food and Nutrition Administration", "FNA"),
        ("2026-07-01", 625, "Food and Nutrition Administration", "FNA"),
    ]:
        reply = lookup(as_of=requested)
        dated = reply["registry_evidence"]["lineage_as_of"]
        assert reply["as_of"] == dated["as_of"] == requested
        assert dated["status"] == "resolved"
        assert dated["agency"] == {
            "fr_id": expected_id, "resource_iri": f"{agencies.FR_AGENCY_URN}{expected_id}",
            "name": name, "regulations_gov_codes": [code],
        }
        transition, = dated["applied_transitions"] if code == "FNA" else dated["subsequent_transitions"]
        assert transition["effective_date"] == "2026-06-24"
        assert transition["result"] == f"{agencies.FR_AGENCY_URN}625"
        assert not dated["subsequent_transitions" if code == "FNA" else "applied_transitions"]


@pytest.mark.parametrize("bad", ["", "2026-02-30", "20260624", "2026-W26-3", "2026-06-24T00:00:00", "2026-6-24"])
def test_bad_as_of_is_refused_in_python_and_mcp(bad):
    args = {"namespace": "federal_register_agency", "identifier": "200", "as_of": bad}
    with pytest.raises(ValueError, match="as_of.*YYYY-MM-DD"):
        vocabulary_mapping.lookup_agency(**args)
    with pytest.raises(ToolError, match="as_of"):
        _tool_data(mcp_server.build_server(), "lookup_agency", args)


@pytest.mark.parametrize(("fr_id", "name", "codes"), [
    (225, "Advisory Council on Historic Preservation", ["ACHP", "HPAC"]),
    (78, "Community Development Financial Institutions Fund", ["CDFI", "CDFIF"]),
    (91, "Corporation for National and Community Service", ["CNCS", "CORP"]),
    (184, "Federal Procurement Policy Office", ["FPPO", "OFPP"]),
])
def test_dated_lineage_counts_organizations_not_codes(fr_id, name, codes):
    server = mcp_server.build_server()

    def lookup(namespace, identifier, **kwargs):
        args = {"namespace": namespace, "identifier": identifier, **kwargs}
        return _tool_data(server, "lookup_agency", args)

    undated = lookup("federal_register_agency", str(fr_id))
    assert undated["status"] == "ambiguous"
    assert sorted(row["source_value"] for row in undated["candidates"]) == codes
    dated = lookup("federal_register_agency", str(fr_id), as_of="2024-01-01")
    assert dated["status"] == "reviewed_mapping"
    lineage = dated["registry_evidence"]["lineage_as_of"]
    assert lineage["status"] == "resolved"
    assert lineage["agency"]["fr_id"] == fr_id
    assert lineage["agency"]["regulations_gov_codes"] == codes
    by_name = lookup("name", name, as_of="2024-01-01")
    assert by_name["registry_evidence"]["lineage_as_of"] == lineage


def test_dated_lookup_does_not_collapse_splits_or_treat_part_of_as_identity():
    split = vocabulary_mapping.lookup_agency("federal_register_agency", "232", as_of="2003-03-01")
    dated = split["registry_evidence"]["lineage_as_of"]
    assert dated["status"] == "ambiguous" and dated["agency"] is None
    assert {item["fr_id"] for item in dated["effective_agencies"]} == {499, 501, 503}
    part = vocabulary_mapping.lookup_agency("name", "U.S. Marine Corps", as_of="2024-01-01")
    assert part["registry_evidence"]["lineage_as_of"]["reason"] == "alias_is_part_of"
    unknown = vocabulary_mapping.lookup_agency("name", "no such organization", as_of="2024-01-01")
    assert unknown["registry_evidence"]["lineage_as_of"]["agency"] is None
    with pytest.raises(ValueError, match="not both"):
        vocabulary_mapping.lookup_agency("name", "EPA", as_of="2024-01-01", on_date="2024-01-01")


@pytest.mark.parametrize("filename", ["view-manifest.json", "tables/agency-registry-events.parquet"])
def test_registry_rejects_symlinks_even_when_their_bytes_match(tmp_path, monkeypatch, filename):
    source = agencies.AGENCY_REGISTRY_VIEW_PATH
    root = tmp_path / "registry"
    shutil.copytree(str(source), root)
    linked = root / filename
    linked.unlink()
    linked.symlink_to(str(source.joinpath(filename)))
    monkeypatch.setattr(agencies, "AGENCY_REGISTRY_VIEW_PATH", root)
    with pytest.raises(ValueError, match="regular RefSpec file"):
        vocabulary_mapping.lookup_agency("federal_register_agency", "200", as_of="2024-01-01")


def test_scoped_history_boundary_keeps_unassigned_functions_open():
    server = mcp_server.build_server()
    def facts(day):
        reply = _tool_data(server, "lookup_agency", {
            "namespace": "federal_register_agency", "identifier": "258", "as_of": day,
        })
        evidence = reply["registry_evidence"]
        if evidence["reviewed_history"]:
            assert evidence["lineage_as_of"]["effective_agencies"] == []
            assert evidence["lineage_as_of"]["status"] == "unresolved"
        return evidence["reviewed_history"]
    assert facts("1999-03-31") == []
    rows = facts("1999-04-01")
    assert {row["kind"] for row in rows} == {"specified_funds", "director_opic_functions", "preserved_delegation"}
    assert all(row["standing"] == "human-reviewed" and row["source"]["sha256"] for row in rows)
    assert next(row for row in rows if row["kind"] == "preserved_delegation")["recipient"] is None


def test_mines_name_discovery_and_dated_lookup_use_the_same_agency(monkeypatch):
    def search(query, limit, schemes):
        assert query in {"Bureau of Mines", "U.S. Bureau of Mines"}
        assert schemes == [refspec_tools.AGENCY_SCHEME]
        return {
            "status": "ok", "match_tier": "bm25", "provenance": {},
            "concepts": [{"id": f"{agencies.FR_AGENCY_URN}290"}],
        }

    monkeypatch.setattr(refspec_tools, "lookup_concept", search)
    server = mcp_server.build_server()

    def lookup(namespace, identifier, as_of="1996-03-30"):
        return _tool_data(server, "lookup_agency", {"namespace": namespace, "identifier": identifier, "as_of": as_of})

    by_id = lookup("federal_register_agency", "290")
    by_name = lookup("name", "Mines Bureau")
    for reply in (by_id, by_name):
        assert reply["status"] == "reviewed_organization"
        evidence = reply["registry_evidence"]
        assert evidence["organization"]["fr_id"] == 290
        assert evidence["lineage_as_of"]["status"] == "unresolved"
        assert evidence["lineage_as_of"]["effective_agencies"] == []
        assert [row["kind"] for row in evidence["reviewed_history"]] == ["function_transfer"] * 3 + ["operational_closure"]
        assert all(row["source"]["url"] and row["source"]["sha256"] for row in evidence["reviewed_history"])

    for name in ("Bureau of Mines", "U.S. Bureau of Mines"):
        discovered = lookup("name", name)
        assert discovered["status"] == "candidates"
        assert discovered["registry_evidence"]["organization"] is None
        candidate, = discovered["name_discovery"]["candidates"]
        assert candidate == {"namespace": "federal_register_agency", "identifier": "290", "name": "Mines Bureau"}
        assert lookup(candidate["namespace"], candidate["identifier"]) == by_id

    early = lookup("federal_register_agency", "290", as_of="1996-03-12")
    assert [row["kind"] for row in early["registry_evidence"]["reviewed_history"]] == ["function_transfer"] * 3
    unknown = lookup("federal_register_agency", "999999")
    assert unknown["status"] == "unmatched" and unknown["registry_evidence"]["organization"] is None
