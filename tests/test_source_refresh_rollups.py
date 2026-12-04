"""The hosted refreshes of the once hand-run families: wiring, raw retention and the no-change exit."""

import contextlib
from datetime import UTC, datetime, timedelta
import hashlib
import json
import shutil
import tomllib
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest
import yaml

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines import administration_policy, treasury_fiscal
from spicy_regs.pipelines.raw_releases import restore_originals
from spicy_regs.pipelines.rollups import source_refreshes as rollups
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication
from tests.generation_fakes import Store
from tests import test_administration_policy_pipeline as policy_fixture
from tests.published_paths import local_paths
from tests.test_grants_opportunities import export_zip as grants_zip, forecast, synopsis
from tests.test_ofac import export_zip as ofac_zip

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
TREASURY = Path(__file__).parent / "fixtures" / "treasury"
ROLLUPS = {
    "treasury_fiscal_app": rollups.TreasuryFiscalRollup,
    "administration_policy_app": rollups.AdministrationPolicyRollup,
    "ofac_sanctions_app": rollups.OfacSanctionsRollup,
    "grants_opportunities_app": rollups.GrantsOpportunitiesRollup,
    "house_disbursements_app": rollups.HouseDisbursementsRollup,
    "fec_financial_profiles_app": rollups.FecFinancialProfilesRollup,
    "congress_sessions_app": rollups.CongressSessionsRollup,
    "sector_comparisons_app": rollups.SectorComparisonsRollup,
    "fara_app": rollups.FaraRollup,
    "statute_compilations_app": rollups.StatuteCompilationsRollup,
}
#: The refreshes whose hosted build path has passed a rehearsal, and the schedule each has run on since.
SCHEDULED = {
    "treasury-fiscal": "43 22 * * *",
    "fec-financial-profiles": "51 11 * * *",
    "grants-opportunities": "47 11 * * *",
    "ofac-sanctions": "17 22 * * *",
    "administration-policy": "13 23 * * *",
    "fara": "23 11 * * 0",
    "statute-compilations": "17 4 * * 0",
}


@pytest.mark.parametrize("app, rollup", ROLLUPS.items(), ids=lambda value: getattr(value, "name", value))
def test_each_refresh_has_a_console_script_and_a_workflow_scheduled_only_once_rehearsed(app, rollup):
    scripts = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())["project"]["scripts"]
    command = f"run-rollup-{rollup.name}"
    assert scripts[command] == f"spicy_regs.pipelines.rollups.source_refreshes:{app}"
    assert all(key.removesuffix(".parquet") in dd.TABLES for key in rollup.outputs or (rollup.output,))
    workflow = yaml.safe_load((WORKFLOWS / f"rollup-{rollup.name}.yml").read_text())
    # A schedule starts running the day it reaches main: none until a hosted rehearsal has passed.
    cron = SCHEDULED.get(rollup.name)
    assert set(workflow[True]) == {"workflow_dispatch"} | ({"schedule"} if cron else set())
    assert workflow[True].get("schedule") == ([{"cron": cron}] if cron else None)
    assert workflow[True]["workflow_dispatch"]["inputs"]["skip_upload"]["default"] is True
    run = workflow["jobs"]["run"]
    assert (run["uses"], run["secrets"], run["with"]["command"]) == ("./.github/workflows/_rollup.yml", "inherit", command)
    declared = yaml.safe_load((WORKFLOWS / "_rollup.yml").read_text())[True]["workflow_call"]["inputs"]
    assert set(run["with"]) <= set(declared)
    assert run["with"]["skip_upload"] == "${{ github.event_name == 'workflow_dispatch' && inputs.skip_upload || false }}"


def generations(output):
    return sorted((output / "generations").iterdir()) if (output / "generations").exists() else []


def published(output):
    """The one generation and evidence artifact a run left, as a publish would upload them."""
    (generation,) = generations(output)
    (evidence,) = output.glob("source-evidence/*/artifact")
    assert local_paths(generation, evidence, also=(str(output.parent),)) == []
    # The ordinary publisher admits the evidence, uploads every blob it names, then the generation.
    store = Store()
    index = publication.publish_generation(generation, client=store, bucket="fixture",
                                           prior_index=publication.empty_index(), evidence_directories=(evidence,))
    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    for event in events:
        if event.get("blob_store") == "central-raw":
            assert "source-evidence/" + event["blob_member"] in store.objects
    assert len(index["families"]) == 1
    return generation, events


def publish_as_prior(monkeypatch, match):
    """Make the published generation's evidence answer ``inherited_event`` from ``match(event, fields)``."""
    monkeypatch.setattr(CaptureEvidence, "inherited_event", lambda self, event, **fields: match(event, fields))


def test_ofac_keeps_its_exports_in_evidence_and_skips_published_ones(tmp_path, monkeypatch):
    archive = ofac_zip()
    digest = "sha256:" + hashlib.sha256(archive).hexdigest()

    def serve(request):
        if request.url.host == "sanctionslistservice.ofac.treas.gov":
            name = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(302, headers={"location": (
                "https://wc2h-sls-prod-public-published.s3.us-gov-west-1.amazonaws.com/Published/a/" + name)})
        return httpx.Response(200, content=archive if "SDN" in request.url.path else ofac_zip("consolidated"),
                              headers={"content-type": "application/zip"})

    monkeypatch.setattr(rollups.OfacSanctionsRollup, "transport", httpx.MockTransport(serve))
    rollups.OfacSanctionsRollup(output_dir=tmp_path / "first").run()
    generation, events = published(tmp_path / "first")
    entities = pq.read_table(generation / "ofac_entity_observations.parquet").to_pylist()
    assert sorted(row["entity_id"] for row in entities) == ["36", "9640"]
    # The transport's capture is the retained original: its bytes are an evidence member bound for R2.
    assert digest in [event["sha256"] for event in events
                      if event["event"] == "capture" and event.get("blob_store") == "central-raw"]
    assert [event["collection_outcome"]["requestedScope"]["selected_list"] for event in events
            if event["event"] == "ofac-source-release"] == ["sdn", "consolidated"]

    publish_as_prior(monkeypatch, lambda event, fields: fields.get("stage") == "ofac-source-archive")
    rollups.OfacSanctionsRollup(output_dir=tmp_path / "unchanged").run()
    assert generations(tmp_path / "unchanged") == []
    (outcome,) = (tmp_path / "unchanged").glob("source-evidence/*/run-outcome.json")
    assert json.loads(outcome.read_bytes())["outcome"] == "complete"


def test_fec_profiles_build_from_the_days_summaries_and_skip_published_ones(tmp_path, monkeypatch):
    import pyarrow as pa

    from tests.test_fec_financial_profiles import candidate, committee, csv_bytes

    bodies = {"candidate": csv_bytes("candidate", [candidate()]), "committee": csv_bytes("committee", [committee()])}
    digests = {kind: "sha256:" + hashlib.sha256(body).hexdigest() for kind, body in bodies.items()}
    serve = httpx.MockTransport(lambda request: httpx.Response(
        200, content=bodies[request.url.path.rsplit("/", 1)[-1].split("_")[0]], headers={"content-type": "text/csv"}))
    monkeypatch.setattr(rollups.FecFinancialProfilesRollup, "transport", serve)
    live_rows = {"candidate": 1, "committee": 1}

    def live(self, directory):
        directory.mkdir()
        pq.write_table(pa.table({"entity_kind": list(live_rows), "witness_count": list(live_rows.values())}),
                       directory / "fec_financial_profiles.parquet")
        return [directory / "fec_financial_profiles.parquet"]

    monkeypatch.setattr(rollups.FecFinancialProfilesRollup, "published_tables", live)
    rollups.FecFinancialProfilesRollup(output_dir=tmp_path / "first").run()
    generation, events = published(tmp_path / "first")
    rows = pq.read_table(generation / "fec_financial_profiles.parquet").to_pylist()
    assert sorted((row["entity_kind"], row["entity_id"]) for row in rows) == [
        ("candidate", "H6CA04230"), ("committee", "C00880898")]
    assert {row["source_sha256"] for row in rows} == set(digests.values()) == {
        event["sha256"] for event in events if event.get("stage") == "fec-summary-capture"
        and event.get("blob_store") == "central-raw"}
    assert not json.loads((generation / "artifact.json").read_text())["spec"].get("parents")

    # Nothing new only when both files are published bytes: either file alone changing rebuilds.
    for held in (("candidate", "committee"), ("candidate",), ("committee",)):
        published_digests = {digests[kind] for kind in held}
        publish_as_prior(monkeypatch, lambda event, fields, published_digests=published_digests: (
            fields.get("stage") == "fec-summary-capture" and fields.get("sha256") in published_digests))
        rollups.FecFinancialProfilesRollup(output_dir=tmp_path / "-".join(held)).run()
        assert len(generations(tmp_path / "-".join(held))) == (0 if len(held) == 2 else 1), held


def test_fec_profiles_keep_the_days_files_in_r2_evidence_when_the_build_refuses(tmp_path, monkeypatch):
    """FEC overwrites both files daily, so a refused build must still leave that day's bytes in R2 evidence."""
    import pyarrow as pa

    from spicy_regs.sources import r2
    from tests.test_fec_financial_profiles import committee, csv_bytes

    bodies = {"candidate": csv_bytes("candidate", []), "committee": csv_bytes("committee", [committee()])}
    serve = httpx.MockTransport(lambda request: httpx.Response(
        200, content=bodies[request.url.path.rsplit("/", 1)[-1].split("_")[0]], headers={"content-type": "text/csv"}))
    monkeypatch.setattr(rollups.FecFinancialProfilesRollup, "transport", serve)

    def live(self, directory):
        directory.mkdir()
        pq.write_table(pa.table({"entity_kind": ["candidate", "committee"], "witness_count": [4540, 1]}),
                       directory / "fec_financial_profiles.parquet")
        return [directory / "fec_financial_profiles.parquet"]

    monkeypatch.setattr(rollups.FecFinancialProfilesRollup, "published_tables", live)
    store = Store()
    monkeypatch.setattr(r2, "verified_target_client", lambda: (store, "fixture"))
    monkeypatch.setattr(r2, "require_credentials", lambda _: None)
    with pytest.raises(ValueError, match="candidate summary CSV holds 0 rows"):
        rollups.FecFinancialProfilesRollup(output_dir=tmp_path / "refused", skip_upload=False).run()
    for body in bodies.values():
        assert store.objects["source-evidence/blobs/sha256/" + hashlib.sha256(body).hexdigest()] == body
    assert any(key.startswith("source-evidence/indexes/fec-summaries/") for key in store.objects)
    assert generations(tmp_path / "refused") == []


def test_grants_takes_the_newest_export_and_skips_a_published_date(tmp_path, monkeypatch):
    newest = (datetime.now(UTC).date() - timedelta(days=2)).isoformat()
    archive = grants_zip(newest, [synopsis(), forecast()])
    stated = {"content-type": "application/zip", "etag": '"export-1"', "content-length": str(len(archive))}
    probed = []

    def serve(request):
        if newest.replace("-", "") not in request.url.path:
            probed.append(request.url.path)
            return httpx.Response(403)
        return httpx.Response(200, headers=stated, content=b"" if request.method == "HEAD" else archive)

    monkeypatch.setattr(rollups.GrantsOpportunitiesRollup, "transport", httpx.MockTransport(serve))
    rollups.GrantsOpportunitiesRollup(output_dir=tmp_path / "first").run()
    generation, events = published(tmp_path / "first")
    rows = pq.read_table(generation / "grants_opportunity_observations.parquet").to_pylist()
    assert sorted((row["opportunity_id"], row["snapshot_date"].isoformat()) for row in rows) == [
        ("00123", newest), ("00456", newest)]
    assert len(probed) >= 2  # today and yesterday hold no export yet
    assert ["sha256:" + hashlib.sha256(archive).hexdigest()] == [
        event["sha256"] for event in events if event["event"] == "capture" and event.get("blob_store") == "central-raw"]

    publish_as_prior(monkeypatch, lambda event, fields: {
        "collection_outcome": {"requestedScope": {"snapshot_date": newest}}})
    rollups.GrantsOpportunitiesRollup(output_dir=tmp_path / "unchanged").run()
    assert generations(tmp_path / "unchanged") == []

    monkeypatch.setattr(rollups.GrantsOpportunitiesRollup, "transport",
                        httpx.MockTransport(lambda request: httpx.Response(403)))
    with pytest.raises(RuntimeError, match="holds no daily export from the last 7 days"):
        rollups.GrantsOpportunitiesRollup(output_dir=tmp_path / "stalled").run()


def test_administration_policy_rebuilds_at_the_head_commit_and_skips_an_unchanged_archive(tmp_path, monkeypatch):
    requests = []
    transport = policy_fixture.archive(requests)
    october = administration_policy.acquire(policy_fixture.OCTOBER, ["46-Biden", "47-Trump"], tmp_path / "acquire",
                                            transport=transport)
    administration_policy.build_from_captures(october, tmp_path / "october")

    def held(self, directory):
        shutil.copytree(tmp_path / "october" / "generation", directory)
        return sorted(directory.glob("administration_policy_*.parquet"))

    monkeypatch.setattr(rollups.AdministrationPolicyRollup, "published_tables", held)
    monkeypatch.setattr(rollups.AdministrationPolicyRollup, "transport", transport)
    monkeypatch.setattr(administration_policy, "head_commit", lambda: policy_fixture.NOVEMBER)
    rollups.AdministrationPolicyRollup(output_dir=tmp_path / "first").run()
    generation, events = published(tmp_path / "first")
    statements = pq.read_table(generation / "administration_policy_statements.parquet").to_pylist()
    assert [(row["administration"], row["archive_commit"], row["document_title"]) for row in statements] == [
        ("46-Biden", policy_fixture.OCTOBER, "Statement on S. 2"),
        ("47-Trump", policy_fixture.NOVEMBER, "Statement on H.R. 1"),
        ("47-Trump", policy_fixture.NOVEMBER, "Statement on H.R. 4"),
    ]
    links = pq.read_table(generation / "administration_policy_bill_links.parquet")
    assert links.schema.equals(rollups.retained_collections.SCHEMAS["administration_policy_bill_links"],
                               check_metadata=True)
    assert pq.read_schema(generation / "administration_policy_statements.parquet").equals(
        rollups.retained_collections.SCHEMAS["administration_policy_statements"], check_metadata=True)
    assert [row["bill_id"] for row in links.to_pylist()] == ["118-s-2", "119-hr-1", "119-hr-4", "119-s-9"]
    assert not any((tmp_path / "first").rglob("*receipt*"))
    assert "etlReceipts" not in json.loads((generation / "artifact.json").read_text())["spec"]
    assert [event["commit"] for event in events if event["event"] == "administration-policy-head"] == [
        policy_fixture.NOVEMBER]
    changed = "sha256:" + hashlib.sha256(policy_fixture.TRUMP_LATER).hexdigest()
    assert changed in [event["sha256"] for event in events
                       if event["event"] == "capture" and event.get("blob_store") == "central-raw"]

    monkeypatch.setattr(administration_policy, "head_commit", lambda: "c" * 40)
    policy_fixture.FILES.update({("c" * 40, name): policy_fixture.FILES[policy_fixture.OCTOBER, name]
                                 for name in ("46-Biden", "47-Trump")})
    rollups.AdministrationPolicyRollup(output_dir=tmp_path / "unchanged").run()
    assert generations(tmp_path / "unchanged") == []

    digest = "sha256:" + "d" * 64
    table_desc = {"sha256": digest, "byteSize": 100, "rows": 1, "columns": [["statement_id", "VARCHAR"]]}
    unpinned_index = {
        "format": "spicy-regs-publication", "version": 2,
        "families": {"administration-policy": {
            "logicalId": "urn:spicy-regs:family:administration-policy",
            "artifactDigest": digest,
            "prefix": f"generations/administration-policy/{'d' * 64}",
            "tables": {
                "administration_policy_statements.parquet": table_desc,
                "administration_policy_bill_links.parquet": table_desc,
            },
            "etlReceipts": {
                "key": "etl_receipts.parquet", "sha256": digest, "byteSize": 100, "rows": 2,
                "columns": [["dataset", "VARCHAR"]], "generationId": digest,
                "datasets": ["administration_policy_statements", "administration_policy_bill_links"],
            },
        }},
    }
    index_path = tmp_path / "unpinned-index.json"
    index_path.write_text(json.dumps(unpinned_index))
    with pytest.raises(publication.PublicationError, match="receipt-archive.json"):
        administration_policy.build_from_captures(october, tmp_path / "refused-cli", read_index=index_path)

    @contextlib.contextmanager
    def snapshot(_url):
        yield unpinned_index

    monkeypatch.setenv("R2_PUBLIC_URL", "https://data.example.test")
    monkeypatch.setattr(publication, "snapshot", snapshot)
    monkeypatch.setattr(administration_policy, "head_commit", lambda: pytest.fail("ran build before pin check"))
    with pytest.raises(publication.PublicationError, match="receipt-archive.json"):
        rollups.AdministrationPolicyRollup(output_dir=tmp_path / "refused-rollup").run()


def test_administration_policy_republishes_unchanged_archive_for_receiptless_migration_or_force_publish(
    tmp_path, monkeypatch
):
    from spicy_regs import generation_retention
    from spicy_regs.source_evidence import ArtifactInput, PRIOR_ROLE

    workflow = yaml.safe_load((WORKFLOWS / "rollup-administration-policy.yml").read_text())
    force_input = workflow[True]["workflow_dispatch"]["inputs"]["force_publish"]
    assert force_input["default"] is False and force_input["required"] is False and force_input["type"] == "boolean"
    assert workflow["jobs"]["run"]["with"]["administration_policy_force_publish"] == (
        "${{ github.event_name == 'workflow_dispatch' && inputs.force_publish || false }}"
    )
    reusable = yaml.safe_load((WORKFLOWS / "_rollup.yml").read_text())
    step = next(s for s in reusable["jobs"]["rollup"]["steps"] if s.get("name") == "Run rollup")
    assert step["env"]["ADMINISTRATION_POLICY_FORCE_PUBLISH"] == "${{ inputs.administration_policy_force_publish }}"

    requests = []
    transport = policy_fixture.archive(requests)
    october = administration_policy.acquire(
        policy_fixture.OCTOBER, ["46-Biden", "47-Trump"], tmp_path / "acquire", transport=transport
    )
    october_artifact, _, _ = administration_policy.build_from_captures(october, tmp_path / "october")
    october_dir = tmp_path / "october" / "generation"

    def held(self, directory):
        shutil.copytree(october_dir, directory)
        return sorted(directory.glob("administration_policy_*.parquet"))

    monkeypatch.setattr(rollups.AdministrationPolicyRollup, "published_tables", held)
    monkeypatch.setattr(rollups.AdministrationPolicyRollup, "transport", transport)
    unchanged_commit = "c" * 40
    policy_fixture.FILES.update(
        {(unchanged_commit, name): policy_fixture.FILES[policy_fixture.OCTOBER, name] for name in ("46-Biden", "47-Trump")}
    )
    monkeypatch.setattr(administration_policy, "head_commit", lambda: unchanged_commit)

    pinned_digest = generation_retention.receipt_archive_pins()["administration_policy_statements"]["artifactDigest"]
    pinned_hex = pinned_digest.removeprefix("sha256:")
    october_tables = json.loads((october_dir / "artifact.json").read_text())["spec"]["tables"]
    live_tables = {}
    for table_key, declared in october_tables.items():
        data = (october_dir / table_key).read_bytes()
        live_tables[table_key] = {
            "sha256": "sha256:" + hashlib.sha256(data).hexdigest(),
            "byteSize": len(data),
            **declared,
        }
    live_with_receipts = {
        "format": "spicy-regs-publication",
        "version": 2,
        "families": {
            "administration-policy": {
                "logicalId": october_artifact.pin.logical_id,
                "artifactDigest": pinned_digest,
                "prefix": f"generations/administration-policy/{pinned_hex}",
                "tables": live_tables,
                "etlReceipts": {
                    "key": "etl_receipts.parquet",
                    "sha256": "sha256:" + "e" * 64,
                    "byteSize": 100,
                    "rows": 2,
                    "columns": [["dataset", "VARCHAR"]],
                    "generationId": "sha256:" + "f" * 64,
                    "datasets": ["administration_policy_statements", "administration_policy_bill_links"],
                },
            }
        },
    }
    live_receiptless = json.loads(json.dumps(live_with_receipts))
    live_receiptless["families"]["administration-policy"].pop("etlReceipts")
    live_receiptless["families"]["administration-policy"]["artifactDigest"] = october_artifact.pin.artifact_digest
    live_receiptless["families"]["administration-policy"]["prefix"] = (
        f"generations/administration-policy/{october_artifact.pin.artifact_digest.removeprefix('sha256:')}"
    )

    active_index = live_with_receipts

    @contextlib.contextmanager
    def snapshot(_url):
        yield active_index

    def fake_inherit(self, prior_index, *, public_url=None):
        self.read_snapshot = prior_index
        prior = prior_index["families"].get(self.family)
        if prior is not None:
            self.prior_input = ArtifactInput(PRIOR_ROLE, prior["logicalId"], prior["artifactDigest"])

    monkeypatch.setenv("R2_PUBLIC_URL", "https://data.example.test")
    monkeypatch.setattr(publication, "snapshot", snapshot)
    monkeypatch.setattr(CaptureEvidence, "inherit", fake_inherit)

    # 1. Live family still has etlReceipts -> unchanged archive still builds a receiptless generation.
    monkeypatch.delenv("ADMINISTRATION_POLICY_FORCE_PUBLISH", raising=False)
    rollups.AdministrationPolicyRollup(output_dir=tmp_path / "migrate").run()
    (migrated_gen,) = generations(tmp_path / "migrate")
    assert "etlReceipts" not in json.loads((migrated_gen / "artifact.json").read_text())["spec"]
    (migrated_evidence,) = (tmp_path / "migrate").glob("source-evidence/*/artifact")
    store = Store()
    store.put_object(
        Bucket="fixture",
        Key=publication.INDEX_V2_KEY,
        Body=json.dumps(live_with_receipts).encode(),
    )
    for table_key, table_desc in live_tables.items():
        store.put_object(
            Bucket="fixture",
            Key=f"generations/administration-policy/{pinned_hex}/{table_key}",
            Body=(october_dir / table_key).read_bytes(),
        )
    published_index = publication.publish_generation(
        migrated_gen,
        client=store,
        bucket="fixture",
        prior_index=live_with_receipts,
        evidence_directories=(migrated_evidence,),
    )
    assert "etlReceipts" not in published_index["families"]["administration-policy"]

    # 2. Live family is already receiptless -> unchanged archive skips normally.
    active_index = live_receiptless
    rollups.AdministrationPolicyRollup(output_dir=tmp_path / "receiptless-unchanged").run()
    assert generations(tmp_path / "receiptless-unchanged") == []

    # 3. Explicit force_publish env flag republishes even when already receiptless; invalid flag fails fast.
    monkeypatch.setenv("ADMINISTRATION_POLICY_FORCE_PUBLISH", "false")
    rollups.AdministrationPolicyRollup(output_dir=tmp_path / "force-false").run()
    assert generations(tmp_path / "force-false") == []

    monkeypatch.setenv("ADMINISTRATION_POLICY_FORCE_PUBLISH", "true")
    rollups.AdministrationPolicyRollup(output_dir=tmp_path / "force-true").run()
    assert len(generations(tmp_path / "force-true")) == 1

    monkeypatch.setenv("ADMINISTRATION_POLICY_FORCE_PUBLISH", "yes")
    with pytest.raises(ValueError, match="ADMINISTRATION_POLICY_FORCE_PUBLISH"):
        rollups.AdministrationPolicyRollup(output_dir=tmp_path / "force-invalid").run()


def test_treasury_adds_listed_debt_days_to_the_published_generation(tmp_path, monkeypatch):
    report = b"%PDF-1.7 retained statement"
    later = (TREASURY / "debt_to_penny-2026-10-16.json").read_bytes().replace(b"2026-10-16", b"2026-10-19")
    listed = [{"record_date": "2026-10-19"}]

    def serve(request):
        if request.url.path.endswith(".pdf"):
            return httpx.Response(200, content=report, headers={"content-type": "application/pdf"})
        if request.url.path.endswith("/publishedfiles"):
            return httpx.Response(200, json=[{"report_date": "2026-09-30", "report_group_id": "5", "path": (
                "/static-data/published-reports/mts/MonthlyTreasuryStatement_202609.pdf")}])
        wanted = request.url.params["filter"]
        if wanted == "record_date:gt:2026-10-16":
            return httpx.Response(200, json={"data": listed, "meta": {"total-count": len(listed)}})
        if wanted == "record_date:eq:2026-10-19":
            return httpx.Response(200, content=later, headers={"content-type": "application/json"})
        name = f"{request.url.path.rsplit('/', 1)[-1]}-{wanted.removeprefix('record_date:eq:')}.json"
        return httpx.Response(200, content=(TREASURY / name).read_bytes(), headers={"content-type": "application/json"})

    transport = httpx.MockTransport(serve)
    selection = treasury_fiscal.acquire(
        [("mts_table_1", datetime(2026, 9, 30).date()), ("mts_table_2", datetime(2026, 9, 30).date()),
         ("debt_to_penny", datetime(2026, 10, 16).date())], [datetime(2026, 9, 30).date()],
        tmp_path / "acquire", transport=transport)
    treasury_fiscal.build_from_captures(selection, tmp_path / "october")

    def held(self, directory):
        shutil.copytree(tmp_path / "october" / "generation", directory)
        return sorted(directory.glob("treasury_*.parquet"))

    monkeypatch.setattr(rollups.TreasuryFiscalRollup, "published_tables", held)
    monkeypatch.setattr(rollups.TreasuryFiscalRollup, "transport", transport)
    rollups.TreasuryFiscalRollup(output_dir=tmp_path / "first").run()
    generation, events = published(tmp_path / "first")
    debt = pq.read_table(generation / "treasury_debt_observations.parquet").to_pylist()
    assert [row["record_date"].isoformat() for row in debt] == ["2026-10-16", "2026-10-19"]
    before = pq.read_table(tmp_path / "october" / "generation" / "treasury_statement_periods.parquet").num_rows
    assert pq.read_table(generation / "treasury_statement_periods.parquet").num_rows == before > 0
    # Every page behind the generation, old and new, and the report control are evidence members again.
    kept = {event["sha256"] for event in events if event["event"] in ("retained-file", "capture")}
    assert {capture["response_sha256"] for scope in selection["releases"] for capture in scope["captures"]} <= kept
    assert {"sha256:" + hashlib.sha256(later).hexdigest(), "sha256:" + hashlib.sha256(report).hexdigest()} <= kept

    del listed[:]
    rollups.TreasuryFiscalRollup(output_dir=tmp_path / "unchanged").run()
    assert generations(tmp_path / "unchanged") == []


def test_treasury_publishes_new_reviewed_mts_edition_via_mts_issue_date(tmp_path, monkeypatch):
    workflow = yaml.safe_load((WORKFLOWS / "rollup-treasury-fiscal.yml").read_text())
    mts_input = workflow[True]["workflow_dispatch"]["inputs"]["mts_issue_date"]
    assert mts_input["default"] == "" and mts_input["required"] is False

    report_0331 = b"%PDF-1.7 statement 2026-03-31"
    report_0930 = b"%PDF-1.7 statement 2026-09-30"

    def serve(request):
        if request.url.path.endswith("202603.pdf"):
            return httpx.Response(200, content=report_0331, headers={"content-type": "application/pdf"})
        if request.url.path.endswith("202609.pdf"):
            return httpx.Response(200, content=report_0930, headers={"content-type": "application/pdf"})
        if request.url.path.endswith("/publishedfiles"):
            return httpx.Response(
                200,
                json=[
                    {
                        "report_date": "2026-03-31",
                        "report_group_id": "5",
                        "path": "/static-data/published-reports/mts/MonthlyTreasuryStatement_202603.pdf",
                    },
                    {
                        "report_date": "2026-09-30",
                        "report_group_id": "5",
                        "path": "/static-data/published-reports/mts/MonthlyTreasuryStatement_202609.pdf",
                    },
                ],
            )
        wanted = request.url.params["filter"]
        if wanted.startswith("record_date:gt:"):
            return httpx.Response(200, json={"data": [], "meta": {"total-count": 0}})
        name = f"{request.url.path.rsplit('/', 1)[-1]}-{wanted.removeprefix('record_date:eq:')}.json"
        return httpx.Response(200, content=(TREASURY / name).read_bytes(), headers={"content-type": "application/json"})

    transport = httpx.MockTransport(serve)
    selection = treasury_fiscal.acquire(
        [
            ("mts_table_1", datetime(2026, 3, 31).date()),
            ("mts_table_2", datetime(2026, 3, 31).date()),
            ("debt_to_penny", datetime(2026, 10, 16).date()),
        ],
        [datetime(2026, 3, 31).date()],
        tmp_path / "acquire",
        transport=transport,
    )
    treasury_fiscal.build_from_captures(selection, tmp_path / "march")

    def held(self, directory):
        shutil.copytree(tmp_path / "march" / "generation", directory)
        return sorted(directory.glob("treasury_*.parquet"))

    monkeypatch.setattr(rollups.TreasuryFiscalRollup, "published_tables", held)
    monkeypatch.setattr(rollups.TreasuryFiscalRollup, "transport", transport)
    monkeypatch.setenv("TREASURY_MTS_ISSUE_DATE", "2026-09-30")
    rollups.TreasuryFiscalRollup(output_dir=tmp_path / "added").run()
    generation, _events = published(tmp_path / "added")
    periods = pq.read_table(generation / "treasury_statement_periods.parquet").to_pylist()
    assert {row["report_date"].isoformat() for row in periods} == {"2026-03-31", "2026-09-30"}

    # Already-published MTS date with no new debt dates exits cleanly as Unchanged.
    monkeypatch.setenv("TREASURY_MTS_ISSUE_DATE", "2026-03-31")
    rollups.TreasuryFiscalRollup(output_dir=tmp_path / "already").run()
    assert generations(tmp_path / "already") == []


def test_published_evidence_restores_the_originals_a_runner_lacks(tmp_path):
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    page = b'{"data": []}'
    digest = "sha256:" + hashlib.sha256(page).hexdigest()
    requests = []

    def serve(request):
        requests.append(str(request.url))
        return httpx.Response(200, content=page)

    store = CentralRawArchiveStore(tmp_path / "runner-raw")
    transport = httpx.MockTransport(serve)
    assert restore_originals(store, [digest, digest], "https://data.example", max_bytes=64, transport=transport) == 1
    assert requests == [f"https://data.example/source-evidence/blobs/sha256/{digest[7:]}"]
    assert store.describe_blob(digest, len(page))["encoding"] == "raw"
    assert restore_originals(store, [digest], "https://data.example", max_bytes=64, transport=transport) == 0
    with pytest.raises(ValueError, match="differs from its address"):
        restore_originals(store, ["sha256:" + "0" * 64], "https://data.example", max_bytes=64, transport=transport)


def test_house_rebuilds_from_restored_originals_when_the_house_lists_a_quarter(tmp_path, monkeypatch):
    """A runner's raw archive starts empty: the published originals come back from R2 evidence, the new quarter
    from the House, and the published quarter rebuilds value for value."""
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    from spicy_regs.pipelines import house_disbursements as house
    from tests import test_house_disbursements as fixture

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    house.build(fixture.normalized(tmp_path), tmp_path / "first")
    workstation = CentralRawArchiveStore(tmp_path / "raw", create=False)
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "runner-raw"))

    def download_members(key, directory):
        shutil.copytree(tmp_path / "first" / "generation" / key.removesuffix(".parquet"),
                        directory / key.removesuffix(".parquet"))

    monkeypatch.setattr(rollups.r2, "download_members", download_members)
    q2 = {kind: fixture.ROOT_URL + f"q2-{kind}.csv" for kind in ("detail", "summary")}
    bodies: dict[str, bytes] = {q2["detail"]: (b"ORGANIZATION,PROGRAM,SORT SUBTOTAL DESCRIPTION,SORT SEQUENCE,TRANSACTION DATE,"
                             b"DATA SOURCE,DOCUMENT,VENDOR NAME,PERFORM START DT,PERFORM END DT,DESCRIPTION,AMOUNT\r\n"
                             b"Office,Program,Travel,DETAIL,2-Apr-20,AP,00032,Payee,2-Apr-20,3-Apr-20,Travel,5.00\r\n"),
              q2["summary"]: b"ORGANIZATION,PROGRAM,DESCRIPTION,YTD AMOUNT,QTD AMOUNT\r\nOffice,Program,Travel,5.00,5.00\r\n"}
    requests = []

    def serve(request):
        requests.append(str(request.url))
        if "/source-evidence/blobs/sha256/" in request.url.path:
            with workstation.open("sha256:" + request.url.path.rsplit("/", 1)[-1]) as stream:
                return httpx.Response(200, content=stream.read())
        return httpx.Response(200, content=bodies[str(request.url)], headers={"Content-Type": "text/csv"})

    monkeypatch.setattr(rollups.HouseDisbursementsRollup, "transport", httpx.MockTransport(serve))
    fixture._listing(monkeypatch, (fixture.ROOT_URL + "detail.csv", "detail", "2020-01-01", "2020-03-31"))
    rollups.HouseDisbursementsRollup(output_dir=tmp_path / "unchanged").run()
    assert generations(tmp_path / "unchanged") == [] and requests == []

    fixture._listing(monkeypatch, *((url, kind, "2020-04-01", "2020-06-30") for kind, url in q2.items()))
    rollups.HouseDisbursementsRollup(output_dir=tmp_path / "hosted").run()
    assert sum("/source-evidence/blobs/" in url for url in requests) == 2 and set(q2.values()) <= set(requests)
    generation, events = published(tmp_path / "hosted")
    for table in house.TABLES.values():
        after = fixture._table_rows(generation, table)
        assert {row["report_quarter"] for row in after} == {1, 2}
        assert [{**row, "normalization_receipt_sha256": None} for row in after if row["report_quarter"] == 1] == [
            {**row, "normalization_receipt_sha256": None}
            for row in fixture._table_rows(tmp_path / "first" / "generation", table)]
    stages = {event.get("stage") for event in events}
    assert {"house-acquisition-journal", "house-csv-original"} <= stages
    assert sum(event.get("blob_store") == "central-raw" for event in events) == 4


def test_congress_sessions_rollup_builds_and_skips_published_pages(tmp_path, monkeypatch):
    from spicy_regs.pipelines import congress_sessions as cs_pipeline
    from tests import test_congress_sessions as fixture

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    monkeypatch.setattr(rollups.CongressSessionsRollup, "transport", fixture._transport())
    rollups.CongressSessionsRollup(output_dir=tmp_path / "first").run()
    generation, events = published(tmp_path / "first")
    sessions = pq.read_table(generation / "congress_sessions.parquet").to_pylist()
    controls = pq.read_table(generation / "congress_party_control.parquet").to_pylist()
    assert len(sessions) == 6 and len(controls) == 10
    expected_digests = {
        event["sha256"]
        for event in events
        if event["event"] == "capture" and event.get("stage") == cs_pipeline.STAGE
    }
    assert len(expected_digests) == 3

    publish_as_prior(
        monkeypatch,
        lambda event, fields: fields.get("stage") == cs_pipeline.STAGE and fields.get("sha256") in expected_digests,
    )
    rollups.CongressSessionsRollup(output_dir=tmp_path / "unchanged").run()
    assert generations(tmp_path / "unchanged") == []
    (outcome,) = (tmp_path / "unchanged").glob("source-evidence/*/run-outcome.json")
    assert json.loads(outcome.read_bytes())["outcome"] == "complete"


def test_sector_comparisons_rollup_builds_and_skips_unchanged_inputs(tmp_path, monkeypatch):
    from datetime import date
    import pyarrow as pa
    from spicy_regs.pipelines import sector_comparisons as sc_pipeline
    from spicy_regs.transforms import sector_comparisons as sc_transform
    from tests.test_sector_comparisons import FIXTURE

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    config = sc_pipeline.load_rollup_selection()

    capture_bodies = {
        item["sha256"].removeprefix("sha256:"): (
            b"{" + b'"padding":"' + b"x" * (item["byte_size"] - 14) + b'"}'
        )
        for item in config["classification_captures"]
    }
    for item in config["classification_captures"]:
        body = capture_bodies[item["sha256"].removeprefix("sha256:")]
        assert len(body) == item["byte_size"]

    # Build a deterministic config matching the synthetic capture digests while keeping the real NAICS mapping shape.
    patched_config = json.loads(json.dumps(config))
    for item in patched_config["classification_captures"]:
        body = capture_bodies[item["sha256"].removeprefix("sha256:")]
        new_sha = "sha256:" + hashlib.sha256(body).hexdigest()
        capture_bodies[new_sha.removeprefix("sha256:")] = body
        item["sha256"] = new_sha
    # Use the synthetic fixture's mapping + entities so both FEC and LDA observations exercise real classification rows.
    patched_config["mapping"] = FIXTURE["mapping"]
    monkeypatch.setattr(sc_pipeline, "load_rollup_selection", lambda: patched_config)

    def serve_captures(request):
        sha = request.url.path.rsplit("/", 1)[-1]
        if sha in capture_bodies:
            return httpx.Response(200, content=capture_bodies[sha])
        return httpx.Response(404)

    monkeypatch.setattr(rollups.SectorComparisonsRollup, "transport", httpx.MockTransport(serve_captures))

    def write_inputs(target: Path, *, extra_activity: bool = False):
        target.mkdir(parents=True, exist_ok=True)
        fec_rows = [
            {
                **{k: v for k, v in row.items() if k not in {"period_start", "period_end"}},
                "period_start": date.fromisoformat(row["period_start"]),
                "period_end": date.fromisoformat(row["period_end"]),
            }
            for row in FIXTURE["fec"]
        ]
        lda_rows = [
            {
                **{k: v for k, v in row.items() if k not in {"period_start", "period_end"}},
                "period_start": date.fromisoformat(row["period_start"]),
                "period_end": date.fromisoformat(row["period_end"]),
            }
            for row in FIXTURE["lda"]
        ]
        act_rows = list(FIXTURE["activities"])
        if extra_activity:
            act_rows.append({"filing_uuid": FIXTURE["lda"][0]["selected_filing_uuid"], "general_issue_code": "TAX"})
        pq.write_table(pa.Table.from_pylist(fec_rows), target / "fec_financial_profiles.parquet")
        pq.write_table(pa.Table.from_pylist(lda_rows), target / "lobbying_quarterly_profiles.parquet")
        pq.write_table(pa.Table.from_pylist(act_rows), target / "lobbying_activities.parquet")

    first_dir = tmp_path / "first"
    write_inputs(first_dir)
    rollups.SectorComparisonsRollup(output_dir=first_dir).run()
    generation, events = published(first_dir)
    comparisons = pq.read_table(generation / "sector_financial_comparisons.parquet").to_pylist()
    evidence_rows = pq.read_table(generation / "sector_classification_evidence.parquet").to_pylist()
    issues = pq.read_table(generation / "lobbying_issue_financial_observations.parquet").to_pylist()
    assert len(comparisons) == 16 and len(evidence_rows) == 5
    assert len(issues) == len(
        sc_transform.issue_views(FIXTURE["lda"], FIXTURE["activities"], source_generation="sha256:x")
    )
    inputs_event = next(e for e in events if e["event"] == "sector-comparison-inputs")
    assert sum(e.get("blob_store") == "central-raw" for e in events) == len(patched_config["classification_captures"])

    unchanged_dir = tmp_path / "unchanged"
    write_inputs(unchanged_dir)
    publish_as_prior(
        monkeypatch,
        lambda event, fields: (
            event == "sector-comparison-inputs"
            and fields.get("selection_sha256") == inputs_event["selection_sha256"]
            and fields.get("lda_activities_sha256") == inputs_event["lda_activities_sha256"]
        ),
    )
    rollups.SectorComparisonsRollup(output_dir=unchanged_dir).run()
    assert generations(unchanged_dir) == []
    (outcome,) = unchanged_dir.glob("source-evidence/*/run-outcome.json")
    assert json.loads(outcome.read_bytes())["outcome"] == "complete"

    # Changing only lobbying_activities.parquet (without changing FEC or LDA profiles) must rebuild.
    changed_act_dir = tmp_path / "changed-activities"
    write_inputs(changed_act_dir, extra_activity=True)
    rollups.SectorComparisonsRollup(output_dir=changed_act_dir).run()
    assert len(generations(changed_act_dir)) == 1


def test_fara_rollup_publishes_hash_only_receipts_free_and_skips_unchanged_reruns(tmp_path, monkeypatch):
    """Full FARA rollup lifecycle: 4-table pilot -> 5-table cutover -> unchanged no-op -> code/parser rebuild -> data update."""
    from spicy_docs.sources.fara import export_url
    from spicy_regs import generations as gen_mod
    from spicy_regs.contract_types import described_schema
    from spicy_regs.parquet_rows import write_rows
    from spicy_regs.pipelines import fara
    from spicy_regs.sources import r2
    from spicy_regs.transforms.build_fara import SCHEMAS as FARA_SCHEMAS
    from tests.test_fara import export as fara_export, originals as fara_originals

    live_url = "https://published.example"
    monkeypatch.setenv("R2_PUBLIC_URL", live_url)
    monkeypatch.setenv("R2_BUCKET_NAME", "fixture")
    monkeypatch.delenv("CLOUDFLARE_API_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDFLARE_ZONE_ID", raising=False)

    store = Store()

    def fake_bounded_get(url, *, allow_missing=False, **_):
        raw = store.objects.get(url.removeprefix(live_url + "/"))
        if raw is None and not allow_missing:
            raise AssertionError(f"Missing fixture object: {url}")
        return raw

    monkeypatch.setattr(publication, "_bounded_get", fake_bounded_get)
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "require_credentials", lambda _: None)
    # Must never carry stale R2 Parquet bytes forward when rebuilding on code/parser changes.
    monkeypatch.setattr(
        r2,
        "download_members",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("FaraRollup must rebuild from ZIPs, not carry stale R2 tables")),
    )

    # 0. Seed a 4-table pilot prior generation (missing fara_short_forms.parquet) in the live Store.
    pilot_dir = tmp_path / "pilot"
    (pilot_dir / "tables").mkdir(parents=True)
    pilot_tables = [name for name in FARA_SCHEMAS if name != "fara_short_forms"]
    pilot_files = [write_rows([], pilot_dir / "tables" / f"{name}.parquet", FARA_SCHEMAS[name]) for name in pilot_tables]
    pilot_ev = CaptureEvidence(pilot_dir / "ev", "fara")
    pilot_ev.event("pilot-seed", note="4-table pilot before ss-3u95")
    pilot_ev.seal(outcome="build-complete")
    pilot_ev.finish()
    gen_mod.build_generation(
        pilot_dir / "generation",
        family="fara",
        files=pilot_files,
        expected_keys=tuple(f"{name}.parquet" for name in pilot_tables),
        schemas={name: described_schema(FARA_SCHEMAS[name]) for name in pilot_tables},
        inputs=pilot_ev.inputs(),
    )
    pilot_index = publication.publish_generation(
        pilot_dir / "generation",
        client=store,
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(pilot_ev.artifact_dir,),
    )
    assert "fara_short_forms.parquet" not in pilot_index["families"]["fara"]["tables"]

    bodies = {export_url(kind): body for kind, body in fara_originals(include_public_office=True).items()}

    def serve_fara(request):
        return httpx.Response(200, content=bodies[str(request.url)], headers={"content-type": "application/zip"})

    monkeypatch.setattr(rollups.FaraRollup, "transport", httpx.MockTransport(serve_fara))

    # 1. Cutover from 4-table pilot -> 5-table full FARA (added_tables active, receipts-free, hash_only, 0 R2 blobs).
    first_dir = tmp_path / "first"
    rollups.FaraRollup(output_dir=first_dir, skip_upload=False).run()
    (generation,) = generations(first_dir)
    (evidence,) = first_dir.glob("source-evidence/*/artifact")
    assert local_paths(generation, evidence, also=(str(first_dir.parent),)) == []

    index = publication.parse_index(store.objects[publication.INDEX_V2_KEY])
    first_digest = index["families"]["fara"]["artifactDigest"]
    assert "etlReceipts" not in index["families"]["fara"]
    assert set(index["families"]["fara"]["tables"]) == {
        "fara_registrants.parquet",
        "fara_foreign_principals.parquet",
        "fara_filings.parquet",
        "fara_short_forms.parquet",
        "fara_snapshots.parquet",
    }
    assert pq.read_table(generation / "fara_short_forms.parquet").num_rows == 1
    zip_blob_keys = {"source-evidence/blobs/sha256/" + hashlib.sha256(b).hexdigest() for b in bodies.values()}
    assert zip_blob_keys.isdisjoint(store.objects)
    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    captures = [e for e in events if e["event"] == "capture" and e["stage"] == fara.STAGE]
    assert len(captures) == 4
    assert all(c["evidence_policy"] == "hash_only" and c["body_retained"] is False and "blob_member" not in c for c in captures)

    # 2. Unchanged rerun against the live 5-table Store: zero generations, zero R2 writes.
    store.writes.clear()
    before_keys = dict(store.objects)
    unchanged_dir = tmp_path / "unchanged"
    rollups.FaraRollup(output_dir=unchanged_dir, skip_upload=False).run()
    assert generations(unchanged_dir) == []
    assert store.writes == []
    assert store.objects == before_keys
    (outcome,) = unchanged_dir.glob("source-evidence/*/run-outcome.json")
    assert json.loads(outcome.read_bytes())["outcome"] == "complete"

    # 3. Code change (bumped implementation_id) with UNCHANGED ZIPs must rebuild fresh tables (not skip or carry stale).
    bumped_impl = "urn:spicy:implementation:git:" + "1" * 40
    monkeypatch.setattr(gen_mod, "implementation_id", lambda: bumped_impl)
    code_bump_dir = tmp_path / "code-bump"
    rollups.FaraRollup(output_dir=code_bump_dir, skip_upload=False).run()
    assert len(generations(code_bump_dir)) == 1
    code_bump_index = publication.parse_index(store.objects[publication.INDEX_V2_KEY])
    assert code_bump_index["families"]["fara"]["artifactDigest"] != first_digest
    assert zip_blob_keys.isdisjoint(store.objects)

    # 4. Parser version change with UNCHANGED ZIPs must rebuild fresh tables too (added_tables inert).
    monkeypatch.setattr(fara, "parser_version", lambda: "fara-bulk-v2:sha256:" + "a" * 64)
    parser_bump_dir = tmp_path / "parser-bump"
    rollups.FaraRollup(output_dir=parser_bump_dir, skip_upload=False).run()
    assert len(generations(parser_bump_dir)) == 1
    parser_bump_digest = publication.parse_index(store.objects[publication.INDEX_V2_KEY])["families"]["fara"]["artifactDigest"]
    assert parser_bump_digest != code_bump_index["families"]["fara"]["artifactDigest"]

    # 5. Subsequent data update (ShortForms gains a second agent) publishes cleanly with added_tables inert.
    bodies[export_url("ShortForms")] = fara_export(
        "ShortForms",
        [
            {
                "Registration_number": "0012",
                "Registration_date": "01/08/2016",
                "Registrant_name": "Agent",
                "Short_form_date": "01/08/2016",
                "Short_form_last_name": "O’Brien",
                "Short_form_first_name": "Pat",
            },
            {
                "Registration_number": "0012",
                "Registration_date": "01/08/2016",
                "Registrant_name": "Agent",
                "Short_form_date": "02/01/2016",
                "Short_form_last_name": "Smith",
                "Short_form_first_name": "Alex",
            },
        ],
    )
    updated_dir = tmp_path / "updated-data"
    rollups.FaraRollup(output_dir=updated_dir, skip_upload=False).run()
    (updated_gen,) = generations(updated_dir)
    assert pq.read_table(updated_gen / "fara_short_forms.parquet").num_rows == 2
    updated_zip_blob_keys = {"source-evidence/blobs/sha256/" + hashlib.sha256(b).hexdigest() for b in bodies.values()}
    assert updated_zip_blob_keys.isdisjoint(store.objects)
