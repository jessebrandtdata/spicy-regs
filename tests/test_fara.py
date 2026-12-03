"""Real FARA bulk exports through single-pass hash_only generation/publication and ordinary SQL queries."""

import hashlib
import io
import json
from copy import deepcopy
from xml.sax.saxutils import escape
from zipfile import ZipFile

import httpx
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary, mcp_server
from spicy_regs.pipelines import fara
from spicy_regs.source_evidence import CaptureEvidence, EvidenceMemberSource, acquisition_evidence
from spicy_regs.sources import publication
from tests.generation_fakes import Store

URL = "https://efile.fara.gov/docs/0012-Exhibit-AB-20160224-3.pdf"
PAREN_URL = "https://efile.fara.gov/docs/0012-Conflict-Provision-(18USC219)-20090710-1.pdf"


def export(kind, rows):
    from spicy_docs.sources.fara import XML_ROOTS

    text = '<?xml version="1.0"?>' + f"<{XML_ROOTS[kind]}>"
    for row in rows:
        text += "<ROW>" + "".join(f"<{key}>{escape(value)}</{key}>" for key, value in row.items()) + "</ROW>"
    text += f"</{XML_ROOTS[kind]}>"
    body = io.BytesIO()
    with ZipFile(body, "w") as archive:
        archive.writestr(f"FARA_All_{kind}.xml", text.encode("cp1252"))
    return body.getvalue()


def originals(*, ambiguous=False, include_public_office=False):
    principal = {
        "Registration_number": "0012",
        "Foreign_principal": "Ilir Meta",
        "FP_registration_date": "02/24/2016",
        "FP_termination_date": "06/01/2017",
        "Country_location_represented": "ALBANIA",
    }
    registrants = [
        {
            "Registration_Number": "0012",
            "Name": "Agent",
            "Registration_Date": "01/08/2016",
            "Termination_Date": "06/01/2017",
        }
    ]
    filings = [
        {
            "REGISTRATION_NUMBER": "0012",
            "CDATE_STAMPED": "02/24/2016",
            "DOCUMENT_TYPE": "Exhibit AB",
            "FOREIGN_PRINCIPAL_NAME": "Ilir Meta",
            "FOREIGN_PRINCIPAL_COUNTRY": "ALBANIA",
            "URL": URL,
        },
        {
            "REGISTRATION_NUMBER": "0012",
            "CDATE_STAMPED": "12/01/2026",
            "DOCUMENT_TYPE": "Amendment",
            "URL": "https://efile.fara.gov/docs/0012-Amendment-20261201-1.pdf",
        },
    ]
    if include_public_office:
        filings.extend([
            {
                "REGISTRATION_NUMBER": "0012",
                "CDATE_STAMPED": "07/10/2009",
                "DOCUMENT_TYPE": "Conflict Provision",
                "URL": PAREN_URL,
            },
            {
                "REGISTRATION_NUMBER": "0012",
                "CDATE_STAMPED": "01/15/1980",
                "DOCUMENT_TYPE": "Supplemental Statement",
                "URL": "Available-FARA-Public-Office",
            },
        ])
    short_forms = [
        {
            "Registration_number": "0012",
            "Registration_date": "01/08/2016",
            "Registrant_name": "Agent",
            "Short_form_date": "01/08/2016",
            "Short_form_last_name": "O’Brien",
            "Short_form_first_name": "Pat",
            "Address_1": "100 Main St",
            "City": "Washington",
            "State": "DC",
            "Zip": " 20001",
        }
    ]
    return {
        "Registrants": export("Registrants", registrants),
        "ForeignPrincipals": export("ForeignPrincipals", [principal, principal] if ambiguous else [principal]),
        "RegistrantDocs": export("RegistrantDocs", filings),
        "ShortForms": export("ShortForms", short_forms),
    }


def retained(tmp_path, *, ambiguous=False, registration_numbers=("0012",), include_pdf=True, include_public_office=False):
    from spicy_docs.sources.fara import export_url, fara_scope

    releases = []
    with acquisition_evidence("fara", output_dir=tmp_path / "inputs") as evidence:
        for kind, raw in originals(ambiguous=ambiguous, include_public_office=include_public_office).items():
            url = export_url(kind)
            evidence.retain_bytes(raw, stage="fara-export", raw_source=True, original_location=url)
            capture = {
                "request_url": url,
                "response_sha256": "sha256:" + hashlib.sha256(raw).hexdigest(),
                "byte_size": len(raw),
                "observed_at": "2026-11-13T10:00:00Z",
            }
            releases.append(fara_scope(capture, kind, registration_numbers))
        documents = {}
        if include_pdf:
            pdf = b"%PDF-1.4\nfixture only\n"
            evidence.retain_bytes(pdf, stage="fara-document", raw_source=True, original_location=URL)
            documents[URL] = {
                "request_url": URL,
                "response_sha256": "sha256:" + hashlib.sha256(pdf).hexdigest(),
                "byte_size": len(pdf),
                "observed_at": "2026-11-13T10:00:00Z",
            }
    return {"releases": releases, "documents": documents}


def test_native_source_generation_publication_and_ordinary_consumer(tmp_path, monkeypatch):
    selected = retained(tmp_path, include_public_office=True)
    artifact, evidence = fara.build(selected, tmp_path / "build")
    generation = tmp_path / "build/generation"
    store = Store()
    index = publication.publish_generation(
        generation,
        client=store,
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(evidence,),
    )
    assert index["families"]["fara"]["artifactDigest"] == artifact.pin.artifact_digest
    assert "etlReceipts" not in index["families"]["fara"]
    # hash_only policy: raw bulk ZIPs and PDFs are NOT duplicated into R2 source-evidence/blobs/
    # (only the small JSON selection control file, which is lineage-metadata, is stored).
    ev_source = EvidenceMemberSource(evidence)
    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    raw_events = [e for e in events if e.get("stage") in {fara.STAGE, fara.DOCUMENT_STAGE}]
    assert len(raw_events) == 5
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False and "blob_member" not in e for e in raw_events)
    for e in raw_events:
        assert "blobs/sha256/" + e["sha256"].removeprefix("sha256:") not in set(ev_source.keys())

    monkeypatch.setattr(mcp_server, "DATA_DIR", generation)
    with mcp_server._build_connection() as connection:
        actual = connection.execute("""
            SELECT r.registration_number, p.principal_name, p.native_principal_id, f.document_url,
                   f.association_status, p.relationship_status, f.document_status,
                   sf.short_form_last_name, sf.short_form_status
            FROM fara_registrants r
            JOIN fara_foreign_principals p USING (registration_number)
            JOIN fara_filings f ON f.foreign_principal_observation_id=p.source_record_id
            JOIN fara_short_forms sf USING (registration_number)
        """).fetchall()
    assert actual == [
        ("0012", "Ilir Meta", None, URL, "export_label_unique", "terminated", "retained", "O’Brien", "no_termination_reported")
    ]
    rows = pq.read_table(generation / "fara_filings.parquet").to_pylist()
    assert rows[1]["association_status"] == "registrant_only" and rows[1]["date_after_capture"]
    assert rows[1]["document_status"] == "not_selected" and rows[1]["document_sha256"] is None
    assert rows[2]["document_url"] == PAREN_URL and rows[2]["document_status"] == "not_selected"
    assert rows[3]["document_url"] == "Available-FARA-Public-Office"
    assert rows[3]["document_id"] is None and rows[3]["document_status"] == "public_office_only"
    assert rows[3]["document_review_status"] == "public_office_only"
    assert set(fara.SCHEMAS) <= set(data_dictionary.expected_schemas())
    snapshots = pq.read_table(generation / "fara_snapshots.parquet").to_pylist()
    assert [s["kind"] for s in snapshots] == ["Registrants", "ForeignPrincipals", "RegistrantDocs", "ShortForms"]
    assert all(r["scanned_rows"] == r["selected_rows"] for r in snapshots)


def test_single_zip_read_and_full_population_decoupled_from_pdfs(tmp_path, monkeypatch):
    """Full-population acquire does zero ZIP reads and build reads each of the four ZIPs exactly once."""
    from spicy_docs.sources import fara as fara_source

    calls = []
    real_read_export = fara_source.read_export

    def counting_read_export(body, *, scope):
        calls.append(scope["kind"])
        return real_read_export(body, scope=scope)

    monkeypatch.setattr(fara_source, "read_export", counting_read_export)

    bodies = {fara_source.export_url(kind): body for kind, body in originals(include_public_office=True).items()}
    requests = []

    def serve(request):
        url = str(request.url)
        requests.append(url)
        return httpx.Response(200, content=bodies[url], headers={"content-type": "application/octet-stream"})

    raw_root = tmp_path / "raw"
    selected = fara.acquire(
        None,
        tmp_path / "acquire",
        archive_root=raw_root,
        transport=httpx.MockTransport(serve),
    )
    assert requests == [*bodies]
    assert selected["documents"] == {}
    assert all(scope["registration_numbers"] is None for scope in selected["releases"])
    # Decoupled from PDF downloads: acquire never opens or parses any ZIP.
    assert calls == []

    artifact, evidence = fara.build(selected, tmp_path / "built", archive_root=raw_root)
    assert artifact.pin.artifact_digest.startswith("sha256:") and evidence.is_dir()
    # Single ZIP pass: each of the 4 DOJ bulk exports is read exactly once.
    assert calls == ["Registrants", "ForeignPrincipals", "RegistrantDocs", "ShortForms"]
    assert pq.read_table(tmp_path / "built/generation/fara_short_forms.parquet").num_rows == 1


def test_duplicate_principal_labels_never_resolve_an_entity(tmp_path):
    selected = retained(tmp_path, ambiguous=True)
    fara.build(selected, tmp_path / "build")
    rows = pq.read_table(tmp_path / "build/generation/fara_filings.parquet").to_pylist()
    assert rows[0]["association_status"] == "ambiguous_label"
    assert rows[0]["foreign_principal_observation_id"] is None
    assert len(json.loads(rows[0]["principal_candidates_json"])) == 2


def test_changed_original_or_missing_cohort_never_creates_generation(tmp_path):
    selected = retained(tmp_path)
    selected["releases"][0]["capture"]["byte_size"] += 1
    with pytest.raises(ValueError):
        fara.build(selected, tmp_path / "changed")
    assert not (tmp_path / "changed/generation").exists()
    selected = retained(tmp_path / "again")
    for scope in selected["releases"]:
        scope["registration_numbers"] = ["999"]
    selected["documents"] = {}
    with pytest.raises(ValueError, match="missing"):
        fara.build(selected, tmp_path / "missing")
    assert not (tmp_path / "missing/generation").exists()


def test_unlisted_document_or_unbound_review_refuses(tmp_path):
    selected = retained(tmp_path)
    changed = deepcopy(selected)
    capture = changed["documents"].pop(URL)
    other = "https://efile.fara.gov/docs/99-Exhibit-AB-20160224-3.pdf"
    capture["request_url"] = other
    changed["documents"][other] = capture
    with pytest.raises(ValueError, match="not listed"):
        fara.build(changed, tmp_path / "unlisted")
    changed = deepcopy(selected)
    changed["documents"][URL]["review"] = {"status": "principal_label_differs"}
    with pytest.raises(ValueError, match="visual review"):
        fara.build(changed, tmp_path / "review")


def test_capture_refusal_and_challenge_do_not_create_a_selection(tmp_path):
    from spicy_docs.transport.credentials import CredentialRefusedError
    from spicy_docs.transport.download import AcquisitionError

    for status in (403, 200):
        with pytest.raises((AcquisitionError, CredentialRefusedError)):
            fara.acquire(
                ["0012"],
                tmp_path / str(status),
                transport=httpx.MockTransport(lambda request: httpx.Response(status, content=b"<html>denied</html>")),
            )
        assert not (tmp_path / str(status) / "generation").exists()


def test_successful_acquisition_reuses_normal_archive_transport_and_build(tmp_path):
    from spicy_docs.sources.fara import export_url

    bodies = {export_url(kind): body for kind, body in originals().items()}
    bodies[URL] = b"%PDF-1.4\nfixture only\n"
    requests = []

    def serve(request):
        url = str(request.url)
        requests.append(url)
        return httpx.Response(200, content=bodies[url], headers={"content-type": "application/octet-stream"})

    selected = fara.acquire(["0012"], tmp_path / "acquire", document_urls=[URL], transport=httpx.MockTransport(serve))
    assert requests == [*bodies]
    assert len(selected["releases"]) == 4 and list(selected["documents"]) == [URL]
    artifact, evidence = fara.build(selected, tmp_path / "built")
    assert artifact.pin.artifact_digest.startswith("sha256:") and evidence.is_dir()


def test_capture_bulk_journals_hash_only_without_raw_archive_copy(tmp_path):
    from spicy_docs.sources.fara import export_url

    bodies = {export_url(kind): body for kind, body in originals().items()}
    ev = CaptureEvidence(tmp_path / "ev", fara.FAMILY, archive_root=tmp_path / "raw")
    scopes, zip_paths = fara.capture_bulk(
        ev,
        download_dir=tmp_path / "dl",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=bodies[str(request.url)], headers={"content-type": "application/zip"})
        ),
    )
    ev.finish()
    assert len(scopes) == 4 and set(zip_paths) == {"Registrants", "ForeignPrincipals", "RegistrantDocs", "ShortForms"}
    events = [json.loads(line) for line in (ev.artifact_dir / "journal.jsonl").read_text().splitlines()]
    captures = [e for e in events if e["event"] == "capture" and e["stage"] == fara.STAGE]
    assert len(captures) == 4
    assert all(c["evidence_policy"] == "hash_only" and c["body_retained"] is False and "blob_member" not in c for c in captures)
