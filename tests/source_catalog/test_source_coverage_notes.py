"""Source inventory reviews survive import and carry only across unchanged route and schema/policy."""
import json

import pytest

from spicy_regs.source_catalog.exporter import (
    export,
    resolve_source_coverage_note,
    source_coverage_note,
)
from spicy_regs.source_catalog.importer import Importer
from spicy_regs.source_catalog.publication import import_publications
from spicy_regs.source_catalog.raw_mapping import REGISTRY
from spicy_regs.source_catalog.selection import public_members
from spicy_regs.source_catalog.storage import Inputs, connect, digest, schema


VERSION = "sha256:" + "a" * 64
NEXT_VERSION = "sha256:" + "c" * 64
THIRD_VERSION = "sha256:" + "d" * 64
COLUMNS = [["id", "VARCHAR"], ["updated_at", "VARCHAR"]]
ROUTE = {
    "id": "source:api",
    "collection_id": "source",
    "label": "Publisher API",
    "delivery_method": "api",
    "lifecycle": "active",
    "custodian": "publisher",
    "content_behavior": "snapshot",
    "access_url": "https://api.example/v1/items",
    "periods": [],
}


def observation(**changes):
    return {"id": "source-coverage:example", "collection_id": "source",
            "metadata_kind": "source-coverage", "table": "example",
            "table_version": VERSION, "status": "unknown",
            "note": "Source coverage: unknown; expected versions are not fully enumerated.",
            **changes}


def bound_observation(**changes):
    return {
        **observation(),
        "family": "family",
        "recorded_at": "2026-10-27T12:00:00Z",
        "publication_member": {"columns": COLUMNS, "rows": 10, "byteSize": 100, "sha256": "sha256:" + "1" * 64},
        "source_routes": [{"source_id": "family:api", "publisher": "Publisher", "locator": "https://api.example/v1/items"}],
        "source_identifiers": ["publisher-api"],
        "parent_tables": [],
        **changes,
    }


def bound_table(**changes):
    return {
        "id": "example",
        "family": "family",
        "status": "publication-pinned",
        "artifact_digest": NEXT_VERSION,
        "published_at": "2026-11-27T04:00:00Z",
        "publication_descriptor": {"columns": COLUMNS, "rows": 12, "byteSize": 120, "sha256": "sha256:" + "2" * 64},
        **changes,
    }


def _export_single_table(tmp_path, *, config: dict, table_row: dict, name: str = "run"):
    index = tmp_path / f"{name}.sqlite"
    with connect(index) as db:
        schema(db)
        Importer(db, Inputs(tmp_path), config)
        db.executemany("INSERT INTO metadata VALUES(?,?)", [
            ("generation", json.dumps("sha256:" + "b" * 64)),
            ("generatedAt", json.dumps("2026-11-27T00:00:00Z")),
        ])
        db.execute(
            "INSERT INTO tables VALUES(?,?,?,?)",
            (table_row["id"], config["collections"][0]["id"], table_row["family"], json.dumps(table_row)),
        )
        db.commit()
    output = tmp_path / f"public-{name}"
    manifest = export(index, output)
    detail = json.loads((output / manifest["collections"][0]["detailPath"]).read_text())
    return output, manifest, detail


def test_registry_review_replays_and_exports_without_processing_qualification(tmp_path):
    config = {"collections": [{"id": "source"}], "observations": [observation()]}
    for attempt, version in enumerate([VERSION, VERSION, NEXT_VERSION]):
        _, _, detail = _export_single_table(
            tmp_path,
            config=config,
            table_row={"id": "example", "family": "family", "status": "publication-pinned", "artifact_digest": version},
            name=f"legacy-{attempt}",
        )
        if version == VERSION:
            assert detail["tables"][0]["coverageNote"] == observation()["note"]
            assert "coverageNoteMatch" not in detail["tables"][0]
            assert "coverageNoteReviewedVersion" not in detail["tables"][0]
        else:
            assert "coverageNote" not in detail["tables"][0]
        assert detail["observations"] == []
        assert "publication" not in detail["tables"][0]
        assert detail["coverage"]["completenessDenominator"] is None


@pytest.fixture(scope="module")
def cfr_review():
    registry = json.loads(REGISTRY.read_text())
    cid = "family:cfr-sections"
    config = {
        "collections": [item for item in registry["collections"] if item["id"] == cid],
        "routes": [item for item in registry["routes"] if item["collection_id"] == cid],
        "observations": [item for item in registry["observations"] if item["collection_id"] == cid],
    }
    coverage = next(
        item for item in config["observations"] if item["id"].startswith("source-coverage:cfr_sections:8a8f122")
    )
    return config, coverage


@pytest.mark.parametrize(("exact", "published_at"), [
    pytest.param(True, "2026-10-27T20:00:00Z", id="dated-exact"),
    pytest.param(True, None, id="undated-exact"),
    pytest.param(False, "2026-10-28T03:00:00Z", id="later"),
    pytest.param(False, "2026-10-27T20:00:00Z", id="earlier"),
    pytest.param(False, None, id="undated-other"),
])
def test_cfr_coverage_exports_corrected_edition_only_at_the_reviewed_version(tmp_path, cfr_review, exact, published_at):
    config, coverage = cfr_review
    assert coverage["carry_forward"] is False
    assert "routes" not in coverage
    assert "retained_receipt_directories" not in config["collections"][0]
    inventory = next(
        item for item in config["observations"] if item["id"] == coverage["source_inventory_review"]
    )
    for review in (coverage, inventory):
        assert review["recorded_at"] == "2026-10-28T02:38:57.822203+00:00"
        assert review["prior_review_recorded_at"] == "2026-10-27T18:15:03.021893+00:00"
    assert coverage["source_set"]["status"] == "unknown"
    canonical = inventory["canonical_edition_metadata"]
    assert canonical == {
        "source_url": "https://www.govinfo.gov/metadata/pkg/CFR-2025-title1-vol1/mods.xml",
        "http_status": 200,
        "sha256": "sha256:6ae66a2ba6939c1c0c307199dcab3ba69aa1e607f3a4640dc58ba17b2aa4ceed",
        "bytes": 1342199,
        "accessId": "CFR-2025-title1-vol1",
        "dateIssued": "2025-01-01",
        "isCoverOnly": True,
        "originalDateIssued": "2023-01-01",
    }
    failed = inventory["failed_request"]
    receipt = {
        "path": "private-evidence-locator:sha256:e3ba16f74de74577af0e750c965d53a786a6a6eed5ed167a07b7c692b0f9c4dd",
        "sha256": "sha256:37c451637629dddec4976602d3a64c2b9758ffc85061afdb68b25e92c3fb3163",
        "bytes": 488,
    }
    assert failed == {
        "source_url": "https://www.govinfo.gov/content/pkg/CFR-2025-title1-vol1/mods.xml",
        "http_status": 404,
        "content_type": "text/html",
        "sha256": "sha256:55f7d9e99b8e2d4e0e193b2f0275501e6d9c1ebd29cadbea6a0da48a8587e3e0",
        "bytes": 146,
        "receipt": receipt,
    }
    assert receipt in inventory["inventories"][0]["evidence_refs"]

    version = coverage["table_version"]
    table_row = bound_table(
        id="cfr_sections", family="cfr-sections", artifact_digest=version if exact else NEXT_VERSION,
        published_at=published_at, publication_descriptor=coverage["publication_member"],
    )
    if published_at is None:
        del table_row["published_at"]
    _, _, detail = _export_single_table(tmp_path, config=config, table_row=table_row)
    table = detail["tables"][0]
    evidence = [("observations", item) for item in config["observations"]]
    resolved = resolve_source_coverage_note(table_row, evidence, routes=config["routes"])
    if exact:
        assert resolved == {"note": coverage["note"], "match": "exact", "carried": False, "reviewed_version": version}
        assert table["coverageNote"] == coverage["note"]
    else:
        assert resolved is None
        assert "coverageNote" not in table
    assert "coverageNoteMatch" not in table
    assert "coverageNoteReviewedVersion" not in table
    note = next(item["note"] for item in detail["observations"] if item["id"] == inventory["id"])
    assert note == inventory["note"]
    assert f'{canonical["source_url"]} returned HTTP 200' in note
    assert "cover-only issue dated January 1, 2025" in note
    assert "carrying the January 1, 2023 text" in note
    assert "Both retained annual XML responses, from the bulkdata and package routes, print that 2023 revision date." in note
    assert f'{failed["source_url"]} returned HTTP 404 HTML (146 bytes' in note
    assert "488-byte parser-probe request receipt" in note
    assert "sha256:37c45163" in note and "private-evidence-locator:sha256:e3ba16f7" in note
    assert "1,926 granule IDs for CFR-2025-title14-vol4" in note
    assert "The XML body version and digest for that volume remain unknown." in note
    table_input_sentence = "The exact input files for the published cfr_sections table remain unknown."
    assert table_input_sentence not in note
    assert table_input_sentence in coverage["note"]
    assert "unconfirmed" not in note.lower()


def test_review_for_another_table_version_does_not_transfer():
    evidence = [("observations", observation())]
    assert source_coverage_note({"id": "example", "artifact_digest": NEXT_VERSION}, evidence) is None
    assert source_coverage_note({"id": "other", "artifact_digest": VERSION}, evidence) is None


@pytest.mark.parametrize("version", [None, "unversioned", "sha256:abc"])
def test_unversioned_or_malformed_table_cannot_select_a_review(version):
    item = observation(table_version=version)
    assert source_coverage_note({"id": "example", "artifact_digest": version}, [("observations", item)]) is None
    item.pop("table_version")
    assert source_coverage_note({"id": "example"}, [("observations", item)]) is None


def test_exact_digest_match_is_not_carried_and_wins_over_other_reviews(tmp_path):
    older = bound_observation(
        id="source-coverage:example:old",
        table_version=VERSION,
        recorded_at="2026-10-20T00:00:00Z",
        note="Older reviewed coverage note.",
    )
    exact = bound_observation(
        id="source-coverage:example:exact",
        table_version=NEXT_VERSION,
        recorded_at="2026-11-27T04:00:00Z",
        prior_review=older["id"],
        note="Exact version reviewed coverage note.",
    )
    resolved = resolve_source_coverage_note(bound_table(artifact_digest=NEXT_VERSION), [("observations", older), ("observations", exact)])
    assert resolved == {
        "note": "Exact version reviewed coverage note.",
        "match": "exact",
        "carried": False,
        "reviewed_version": NEXT_VERSION,
    }
    output, manifest, detail = _export_single_table(
        tmp_path,
        config={"collections": [{"id": "source"}], "routes": [ROUTE], "observations": [older, exact]},
        table_row=bound_table(artifact_digest=NEXT_VERSION),
        name="exact-match",
    )
    exported_table = detail["tables"][0]
    assert exported_table["coverageNote"] == "Exact version reviewed coverage note."
    assert "coverageNoteMatch" not in exported_table
    assert "coverageNoteReviewedVersion" not in exported_table
    public_members(output, manifest["generation"])


def test_routine_data_only_republish_carries_note_and_flags_carried_in_export(tmp_path):
    obs = bound_observation(route_ids=[ROUTE["id"]], policy_version="family-policy/1")
    table = bound_table(policy_version="family-policy/1")
    resolved = resolve_source_coverage_note(table, [("observations", obs)], routes=[ROUTE])
    assert resolved == {
        "note": obs["note"],
        "match": "carried",
        "carried": True,
        "reviewed_version": VERSION,
    }
    output, manifest, detail = _export_single_table(
        tmp_path,
        config={"collections": [{"id": "source"}], "routes": [ROUTE], "observations": [obs]},
        table_row=table,
        name="carried-match",
    )
    exported_table = detail["tables"][0]
    assert exported_table["coverageNote"] == obs["note"]
    assert exported_table["coverageNoteMatch"] == "carried"
    assert exported_table["coverageNoteReviewedVersion"] == VERSION
    assert exported_table["artifactDigest"] == NEXT_VERSION
    assert detail["observations"] == []
    public_members(output, manifest["generation"])


@pytest.mark.parametrize(("version", "published_at", "match"), [
    pytest.param(THIRD_VERSION, "2026-10-20T00:00:00Z", None, id="before-first-review"),
    pytest.param(THIRD_VERSION, "2026-11-01T00:00:00Z", "carried", id="before-exact-only-review"),
    pytest.param(NEXT_VERSION, "2026-11-12T00:00:00Z", "exact", id="exact-only-version"),
    pytest.param(THIRD_VERSION, "2026-11-27T00:00:00Z", None, id="after-exact-only-review"),
])
def test_exact_only_review_supersedes_carried_review(tmp_path, version, published_at, match):
    first = bound_observation(carry_forward=True)
    second = bound_observation(
        id="source-coverage:example:exact-only",
        table_version=NEXT_VERSION,
        recorded_at="2026-11-11T12:00:00Z",
        prior_review=first["id"],
        carry_forward=False,
        note="Exact version reviewed coverage note.",
    )
    _, _, detail = _export_single_table(
        tmp_path,
        config={"collections": [{"id": "source"}], "routes": [ROUTE], "observations": [first, second]},
        table_row=bound_table(artifact_digest=version, published_at=published_at),
    )
    table = detail["tables"][0]
    if match == "carried":
        assert table["coverageNote"] == first["note"]
        assert table["coverageNoteMatch"] == "carried"
        assert table["coverageNoteReviewedVersion"] == VERSION
    elif match == "exact":
        assert table["coverageNote"] == second["note"]
        assert "coverageNoteMatch" not in table
        assert "coverageNoteReviewedVersion" not in table
    else:
        assert "coverageNote" not in table


@pytest.mark.parametrize("version", [VERSION, NEXT_VERSION], ids=["exact-digest", "different-digest"])
@pytest.mark.parametrize("carry_forward", [None, "false"])
def test_carry_forward_requires_a_boolean(carry_forward, version):
    evidence = [("observations", bound_observation(carry_forward=carry_forward))]
    with pytest.raises(ValueError, match="Source coverage carry_forward must be a boolean"):
        resolve_source_coverage_note(bound_table(artifact_digest=version), evidence)


def test_carry_selects_latest_non_superseded_review_at_or_before_live_generation():
    first = bound_observation(
        id="source-coverage:example:v1",
        table_version=VERSION,
        recorded_at="2026-10-27T12:00:00Z",
        note="Initial October review.",
    )
    second = bound_observation(
        id="source-coverage:example:v2",
        table_version=NEXT_VERSION,
        recorded_at="2026-11-11T12:00:00Z",
        prior_review=first["id"],
        note="Refreshed November review.",
    )
    future = bound_observation(
        id="source-coverage:example:v3",
        table_version="sha256:" + "e" * 64,
        recorded_at="2026-12-01T00:00:00Z",
        prior_review=second["id"],
        note="Future December review.",
    )
    evidence = [("observations", first), ("observations", second), ("observations", future)]
    live = bound_table(artifact_digest=THIRD_VERSION, published_at="2026-11-27T04:00:00Z")
    resolved = resolve_source_coverage_note(live, evidence)
    assert resolved == {
        "note": "Refreshed November review.",
        "match": "carried",
        "carried": True,
        "reviewed_version": NEXT_VERSION,
    }
    # A historical generation predating November only sees October's review.
    historical = bound_table(artifact_digest=THIRD_VERSION, published_at="2026-11-01T00:00:00Z")
    assert resolve_source_coverage_note(historical, evidence) == {
        "note": "Initial October review.",
        "match": "carried",
        "carried": True,
        "reviewed_version": VERSION,
    }
    # A generation predating every review carries nothing.
    too_old = bound_table(artifact_digest=THIRD_VERSION, published_at="2026-10-01T00:00:00Z")
    assert resolve_source_coverage_note(too_old, evidence) is None


def test_acquisition_route_changes_invalidate_carry_forward(tmp_path):
    # 1. Collection route ID renamed or added/removed in SQLite routes
    obs_route_id = bound_observation(route_id=ROUTE["id"])
    assert resolve_source_coverage_note(bound_table(), [("observations", obs_route_id)], routes=[ROUTE]) is not None
    renamed_route = {**ROUTE, "id": "source:bulk"}
    assert resolve_source_coverage_note(bound_table(), [("observations", obs_route_id)], routes=[renamed_route]) is None
    assert resolve_source_coverage_note(bound_table(), [("observations", obs_route_id)], routes=[ROUTE, renamed_route]) is None

    # 2. Route definition changed (delivery_method / access_url / custodian) on same route ID
    obs_route_def = bound_observation(routes=[ROUTE])
    assert resolve_source_coverage_note(bound_table(), [("observations", obs_route_def)], routes=[ROUTE]) is not None
    changed_delivery = {**ROUTE, "delivery_method": "bulk"}
    changed_url = {**ROUTE, "access_url": "https://bulk.example/v2/archive.zip"}
    assert resolve_source_coverage_note(bound_table(), [("observations", obs_route_def)], routes=[changed_delivery]) is None
    assert resolve_source_coverage_note(bound_table(), [("observations", obs_route_def)], routes=[changed_url]) is None

    # 3. Table explicit route_id, source_routes, source_identifiers, parent_tables, or derived-from change
    assert resolve_source_coverage_note(bound_table(route_id="source:bulk"), [("observations", obs_route_id)], routes=[ROUTE, renamed_route]) is None
    assert resolve_source_coverage_note(
        bound_table(source_routes=[{"source_id": "family:bulk", "publisher": "Publisher", "locator": "https://bulk.example/archive.zip"}]),
        [("observations", bound_observation())],
    ) is None
    assert resolve_source_coverage_note(
        bound_table(source_identifiers=["different-source"]),
        [("observations", bound_observation())],
    ) is None
    assert resolve_source_coverage_note(
        bound_table(parent_tables=["upstream_table"]),
        [("observations", bound_observation(parent_tables=[]))],
    ) is None
    assert resolve_source_coverage_note(
        bound_table(family_parent_tables=["upstream_table"]),
        [("observations", bound_observation(recorded_family_parent_tables=[]))],
    ) is None
    assert resolve_source_coverage_note(
        bound_table(),
        [
            ("observations", bound_observation(parent_tables=[])),
            ("relationships", {"kind": "derived-from", "from_id": "example", "to_id": "upstream_table"}),
        ],
    ) is None

    # 4. Family change or missing route declaration on observation fails closed
    assert resolve_source_coverage_note(bound_table(family="other-family"), [("observations", bound_observation())]) is None
    no_routes_obs = bound_observation()
    for key in ("source_routes", "source_identifiers", "parent_tables"):
        no_routes_obs.pop(key)
    assert resolve_source_coverage_note(bound_table(), [("observations", no_routes_obs)]) is None

    # 5. End-to-end export omits coverageNote when route changed in SQLite
    _, _, detail = _export_single_table(
        tmp_path,
        config={"collections": [{"id": "source"}], "routes": [changed_delivery], "observations": [obs_route_def]},
        table_row=bound_table(),
        name="route-invalidated",
    )
    assert "coverageNote" not in detail["tables"][0]
    assert "coverageNoteMatch" not in detail["tables"][0]


def test_schema_and_policy_changes_invalidate_carry_forward(tmp_path):
    obs = bound_observation(policy_version="policy/v1")
    matching_table = bound_table(policy_version="policy/v1")
    assert resolve_source_coverage_note(matching_table, [("observations", obs)]) is not None

    # Column added, removed, retyped, reordered, or partitionColumns changed
    schema_variants = [
        {"columns": [*COLUMNS, ["extra_col", "VARCHAR"]]},
        {"columns": [COLUMNS[0]]},
        {"columns": [["id", "BIGINT"], COLUMNS[1]]},
        {"columns": [COLUMNS[1], COLUMNS[0]]},
        {"columns": COLUMNS, "partitionColumns": ["id"]},
    ]
    for desc in schema_variants:
        table = bound_table(policy_version="policy/v1", publication_descriptor=desc)
        assert resolve_source_coverage_note(table, [("observations", obs)]) is None

    # Partitioned table carries when partitionColumns match, invalidates when changed
    part_obs = bound_observation(
        publication_member={"columns": COLUMNS, "partitionColumns": ["id"], "rows": 10, "byteSize": 100},
    )
    part_table = bound_table(
        publication_descriptor={"columns": COLUMNS, "partitionColumns": ["id"], "rows": 20, "byteSize": 200},
    )
    assert resolve_source_coverage_note(part_table, [("observations", part_obs)]) is not None
    assert resolve_source_coverage_note(
        bound_table(publication_descriptor={"columns": COLUMNS, "partitionColumns": ["updated_at"], "rows": 20, "byteSize": 200}),
        [("observations", part_obs)],
    ) is None

    # Policy version / structured policy change or one-sided omission invalidates
    assert resolve_source_coverage_note(bound_table(policy_version="policy/v2"), [("observations", obs)]) is None
    assert resolve_source_coverage_note(bound_table(), [("observations", obs)]) is None
    assert resolve_source_coverage_note(bound_table(policy_version="policy/v1"), [("observations", bound_observation())]) is None
    structured_obs = bound_observation(policy={"policy_version": "v1", "identity_fields": ["id"]})
    assert resolve_source_coverage_note(
        bound_table(policy={"policy_version": "v1", "identity_fields": ["id"]}),
        [("observations", structured_obs)],
    ) is not None
    assert resolve_source_coverage_note(
        bound_table(policy={"policy_version": "v1", "identity_fields": ["id", "updated_at"]}),
        [("observations", structured_obs)],
    ) is None

    # End-to-end export omits coverageNote on schema change
    _, _, detail = _export_single_table(
        tmp_path,
        config={"collections": [{"id": "source"}], "routes": [ROUTE], "observations": [obs]},
        table_row=bound_table(policy_version="policy/v1", publication_descriptor={"columns": [*COLUMNS, ["extra", "VARCHAR"]]}),
        name="schema-invalidated",
    )
    assert "coverageNote" not in detail["tables"][0]


def test_conflicting_reviews_refuse_export_selection():
    # Conflicting exact-digest reviews refuse
    evidence = [("observations", observation()), ("observations", observation(note="Different source coverage."))]
    with pytest.raises(ValueError, match="Conflicting source coverage"):
        source_coverage_note({"id": "example", "artifact_digest": VERSION}, evidence)

    # Conflicting carried reviews tied at the same timestamp refuse
    tied_a = bound_observation(id="source-coverage:example:a", note="First coverage claim.")
    tied_b = bound_observation(id="source-coverage:example:b", note="Second conflicting claim.")
    with pytest.raises(ValueError, match="Conflicting source coverage"):
        resolve_source_coverage_note(bound_table(), [("observations", tied_a), ("observations", tied_b)])

    # Conflicting carried reviews without timestamps or prior_review refuse
    undated_a = bound_observation(id="source-coverage:example:ua", note="Undated claim A.")
    undated_a.pop("recorded_at")
    undated_b = bound_observation(id="source-coverage:example:ub", table_version=THIRD_VERSION, note="Undated claim A.")
    undated_b.pop("recorded_at")
    with pytest.raises(ValueError, match="Conflicting source coverage"):
        resolve_source_coverage_note(bound_table(), [("observations", undated_a), ("observations", undated_b)])

    # Exact duplicate review (same note and same reviewed version) resolves unambiguously
    dup = bound_observation(id="source-coverage:example:dup")
    assert resolve_source_coverage_note(bound_table(), [("observations", bound_observation()), ("observations", dup)]) == {
        "note": bound_observation()["note"],
        "match": "carried",
        "carried": True,
        "reviewed_version": VERSION,
    }


def _write_publication_input(path, value):
    path.write_text(json.dumps(value))
    return {"path": path.name, "sha256": digest(path), "bytes": path.stat().st_size}


def _export_imported_table(tmp_path, *, config, family, entry, generations=()):
    publication = {
        "format": "spicy-regs-publication",
        "version": 2,
        "families": {family: {
            "prefix": f"generations/{family}/{entry['artifactDigest'].removeprefix('sha256:')}",
            "logicalId": f"urn:{family}",
            **entry,
        }},
    }
    receipts = []
    if generations:
        receipts.append(_write_publication_input(tmp_path / "receipts.json", {
            "format": "spicy-publication-inputs",
            "version": 1,
            "generations": generations,
        }))
    selection_path = tmp_path / "selection.json"
    selection_path.write_text(json.dumps({
        "format": "spicy-publication-reconciliation",
        "version": 1,
        "publication": _write_publication_input(tmp_path / "publication.v2.json", publication),
        "receipts": receipts,
    }))
    index = tmp_path / "catalog.sqlite"
    with connect(index) as db:
        schema(db)
        inputs = Inputs(tmp_path)
        Importer(db, inputs, config)
        db.executemany("INSERT INTO metadata VALUES(?,?)", [
            ("generation", json.dumps("sha256:" + "b" * 64)),
            ("generatedAt", json.dumps("2026-11-27T04:05:00Z")),
        ])
        import_publications(db, inputs, selection_path)
        imported_table = json.loads(db.execute("SELECT data FROM tables").fetchone()[0])
        db.commit()
    output = tmp_path / "public"
    manifest = export(index, output)
    detail = json.loads((output / manifest["collections"][0]["detailPath"]).read_text())
    public_members(output, manifest["generation"])
    return imported_table, detail["tables"][0]


@pytest.mark.parametrize(("version", "published_at", "match"), [
    pytest.param(NEXT_VERSION, "2026-11-27T04:00:00Z", "carried", id="dated-carry"),
    pytest.param(NEXT_VERSION, None, None, id="undated-other"),
    pytest.param(VERSION, None, "exact", id="undated-exact"),
])
def test_publication_import_checks_timestamp_for_dated_carry_forward(tmp_path, version, published_at, match):
    obs = bound_observation(carry_forward=True, recorded_family_parent_tables=[])
    entry = {
        "artifactDigest": version,
        "tables": {"example.parquet": {
            "sha256": "sha256:" + "3" * 64,
            "byteSize": 100,
            "rows": 15,
            "columns": COLUMNS,
        }},
    }
    if published_at is not None:
        entry["publishedAt"] = published_at
    imported_table, exported_table = _export_imported_table(
        tmp_path,
        config={
            "collections": [{"id": "source", "families": ["family"]}],
            "routes": [ROUTE],
            "observations": [obs],
        },
        family="family",
        entry=entry,
    )
    if published_at is None:
        assert "published_at" not in imported_table
    else:
        assert imported_table["published_at"] == published_at
    if match is None:
        assert "coverageNote" not in exported_table
    else:
        assert exported_table["coverageNote"] == obs["note"]
    if match == "carried":
        assert exported_table["coverageNoteMatch"] == "carried"
        assert exported_table["coverageNoteReviewedVersion"] == VERSION
    else:
        assert "coverageNoteMatch" not in exported_table
        assert "coverageNoteReviewedVersion" not in exported_table


@pytest.mark.parametrize(("exact", "published_at", "route_changed", "has_generation"), [
    pytest.param(False, "2026-10-28T03:00:00Z", False, True, id="matching-route-with-receipt"),
    pytest.param(False, "2026-10-28T03:00:00Z", True, True, id="changed-route-with-receipt"),
    pytest.param(False, "2026-10-28T03:00:00Z", False, False, id="matching-route-without-receipt"),
    pytest.param(False, "2026-10-28T03:00:00Z", True, False, id="changed-route-without-receipt"),
    pytest.param(True, "2026-10-28T03:00:00Z", False, True, id="dated-exact"),
    pytest.param(True, None, False, False, id="undated-exact"),
])
def test_cfr_publication_import_exports_coverage_for_exact_versions_only(
    tmp_path, cfr_review, exact, published_at, route_changed, has_generation,
):
    config, coverage = cfr_review
    if route_changed:
        config = {**config, "routes": [
            {**route, "access_url": "https://www.govinfo.gov/bulkdata/CFR-alternate"}
            if route["id"] == "family:cfr-sections:cfr" else route
            for route in config["routes"]
        ]}

    family = coverage["family"]
    table = coverage["table"]
    reviewed_version = coverage["table_version"]
    version = reviewed_version if exact else NEXT_VERSION
    descriptor = coverage["publication_member"]
    if not exact:
        descriptor = {**descriptor, "rows": descriptor["rows"] + 1, "sha256": "sha256:" + "3" * 64}
    entry = {"artifactDigest": version, "tables": {f"{table}.parquet": descriptor}}
    if published_at is not None:
        entry["publishedAt"] = published_at
    generation = {
        "family": family, "artifact_digest": version, "complete": False,
        "outputs": [{"table": table, "sha256": descriptor["sha256"], "bytes": descriptor["byteSize"]}],
        "sources": [], "parents": [],
    }
    imported_table, exported_table = _export_imported_table(
        tmp_path, config=config, family=family, entry=entry, generations=[generation] if has_generation else [],
    )

    assert coverage["parent_tables"] == coverage["recorded_family_parent_tables"] == []
    if has_generation:
        assert imported_table["family_parent_tables"] == []
    else:
        assert "family_parent_tables" not in imported_table
    assert {"source_identifiers", "source_routes", "parent_tables"}.isdisjoint(imported_table)
    if "publishedAt" in entry:
        assert imported_table["published_at"] == entry["publishedAt"]
    else:
        assert "published_at" not in imported_table

    assert exported_table["artifactDigest"] == version
    evidence = [("observations", item) for item in config["observations"]]
    resolved = resolve_source_coverage_note(imported_table, evidence, routes=config["routes"])
    if exact:
        assert resolved == {"note": coverage["note"], "match": "exact", "carried": False, "reviewed_version": version}
        assert exported_table["coverageNote"] == coverage["note"]
    else:
        assert resolved is None
        assert "coverageNote" not in exported_table
    assert "coverageNoteMatch" not in exported_table
    assert "coverageNoteReviewedVersion" not in exported_table


@pytest.mark.parametrize("tamper", [
    {"coverageNoteMatch": "guessed"},
    {"coverageNoteMatch": "carried", "coverageNoteReviewedVersion": None},
    {"coverageNoteMatch": "carried", "coverageNoteReviewedVersion": NEXT_VERSION},
    {"coverageNoteMatch": None, "coverageNoteReviewedVersion": VERSION},
])
def test_selection_public_members_rejects_invalid_carried_note_metadata(tmp_path, tamper):
    obs = bound_observation()
    output, manifest, detail = _export_single_table(
        tmp_path,
        config={"collections": [{"id": "source"}], "routes": [ROUTE], "observations": [obs]},
        table_row=bound_table(),
        name="tamper",
    )
    table = detail["tables"][0]
    for key, value in tamper.items():
        if value is None:
            table.pop(key, None)
        else:
            table[key] = value
    detail_path = output / manifest["collections"][0]["detailPath"]
    detail_path.write_text(json.dumps(detail, separators=(",", ":")) + "\n")
    with pytest.raises(ValueError):
        public_members(output, manifest["generation"])
