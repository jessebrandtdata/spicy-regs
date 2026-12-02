import json

import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.build_fec_identity_rollup import resolve_acquisition
from spicy_regs.transforms.fec_identity_context_fields import REGISTRY
from spicy_regs.transforms.fec_identity_receipts import (
    IdentityReceiptWriter,
    read_identity_rows,
)

WITNESS = {
    "source_id": "held-input",
    "source_uri": None,
    "sha256": "sha256:" + "a" * 64,
    "locator": None,
    "body_version": None,
}


def test_every_table_subject_or_processing_roundtrip(tmp_path):
    output = tmp_path / "all"
    with IdentityReceiptWriter(output, generation_id="g1", tables=REGISTRY) as writer:
        for name, rules in REGISTRY.items():
            row = dict.fromkeys(rules["input_fields"])
            for key in rules["identity_fields"]:
                if key in row:
                    row[key] = ("2024" if key == "cycle" else WITNESS["sha256"] if key == "source_sha256" else name + key)
            if name == "fec_reference_source_pages":
                row.update(content_status="body_extracted", text="Public document")
            writer.emit(name, row, input_witness=WITNESS, source_input={"original": None})
    receipts = pq.read_table(output / "etl_receipts.parquet").to_pylist()
    assert len(receipts) == len(REGISTRY)
    receipts_by_dataset = {r["dataset"]: r for r in receipts}
    for name, rules in REGISTRY.items():
        if rules["receipt_only"]:
            assert not (output / (name + ".parquet")).exists()
            assert receipts_by_dataset[name]["outcome"] == "observed"
        else:
            stored = pq.read_table(output / (name + ".parquet"))
            assert stored.num_rows == 1
            assert stored.schema.names == list(rules["subject_fields"])
            assert len(list(read_identity_rows(output, name, generation_id="g1"))) == 1


def test_native_list_nulls_and_multiple_context_witnesses_survive(tmp_path):
    output = tmp_path / "identity"
    table = "fec_committee_observations"
    row = {
        "record_id": "source-observation",
        "candidate_ids_json": '["H4NC05146","N/A",null,"H4NC05146"]',
        "cycles_json": "[2024,true,null,2024]",
    }
    evidence = [
        {"collection_id": "part-a", "witness_sha256": "sha256:" + "b" * 64, "role": "item_fields"},
        {"collection_id": "part-b", "witness_sha256": "sha256:" + "c" * 64, "role": "item_fields"},
    ]
    with IdentityReceiptWriter(output, generation_id="g1", tables=[table]) as writer:
        writer.emit(table, row, input_witness=WITNESS, evidence=evidence)
    subject = pq.read_table(output / (table + ".parquet")).to_pylist()[0]
    assert subject["candidate_ids"] == ["H4NC05146", "N/A", None, "H4NC05146"]
    assert subject["cycles"] == [2024, None, None, 2024]
    assert "cycles_json" not in subject
    receipt = pq.read_table(output / "etl_receipts.parquet").to_pylist()[0]
    assert [w["source_id"] for w in receipt["witnesses"]] == ["held-input", "part-a", "part-b"]
    internal = list(read_identity_rows(output, table, generation_id="g1"))[0]
    assert internal["cycles_json"] == row["cycles_json"]
    assert internal["conversion_diagnostics"]["cycles"][0]["ordinal"] == 1
    with pytest.raises(ValueError):
        list(read_identity_rows(output, table, generation_id=""))


def test_subject_tamper_missing_receipt_duplicate_identity_and_existing_output_refuse(tmp_path):
    table = "fec_quality_notices"
    output = tmp_path / "notices"
    row = {
        "record_id": "notice",
        "notice_kind": "publisher_false_fictitious_filings_list",
        "notice_scope": "source_listed_committee",
        "exclusion_status": "no_automatic_exclusion",
    }
    with pytest.raises(ValueError):
        with IdentityReceiptWriter(output, generation_id="g1", tables=[table]) as writer:
            writer.emit(table, row, input_witness=WITNESS)
            writer.emit(table, row, input_witness=WITNESS)
    assert not output.exists()
    with IdentityReceiptWriter(output, generation_id="g1", tables=[table]) as writer:
        writer.emit(table, row, input_witness=WITNESS)
    with pytest.raises(FileExistsError):
        with IdentityReceiptWriter(output, generation_id="g2", tables=[table]):
            pass
    internal = list(read_identity_rows(output, table, generation_id="g1"))[0]
    assert internal["exclusion_status"] == "no_automatic_exclusion"
    schema = pq.read_schema(output / (table + ".parquet"))
    subject = pq.read_table(output / (table + ".parquet")).to_pylist()[0]
    subject["notice_kind"] = "tampered"
    import pyarrow as pa

    pq.write_table(pa.Table.from_pylist([subject], schema=schema), output / (table + ".parquet"))
    with pytest.raises(ValueError):
        list(read_identity_rows(output, table, generation_id="g1"))


def test_organization_links_subject_columns_and_candidate_view(tmp_path):
    """Owner decision 2026-10-05: the three columns a reader judges a link by are subject columns, not receipt fields."""
    import duckdb
    import pyarrow as pa

    from spicy_regs.pipelines.rollups.fec_tables import write_fec_table
    from spicy_regs.relationship_views import install_relationship_views
    from spicy_regs.transforms.build_org_committee_links import COLUMNS, build_org_committee_links
    from spicy_regs.transforms.fec_identity_receipts import dataset_policy
    from tests.test_org_committee_links import _comment, _committee, _history, _write

    table = "org_committee_links"
    returned = ("match_method", "confidence", "sponsor_name_match")
    policy = dataset_policy(table)
    assert [policy.subject_schema.field(name).type for name in returned] == [pa.string()] * 3
    assert not set(returned) & set(policy.receipt_fields)
    assert {name for name, _ in COLUMNS} == set(REGISTRY[table]["input_fields"])

    inputs = tmp_path / "inputs"
    inputs.mkdir()
    posted = {"posted_date": "2025-03-01T05:00:00Z"}
    _write(
        inputs / "comments.parquet",
        [
            _comment("C-1", "American Physical Therapy Association", **posted),
            _comment("C-2", "National Association of Realtors", **posted),
            _comment("C-3", "Pipeline Safety Trust", **posted),
        ],
    )
    _write(
        inputs / "fec_committees.parquet",
        [
            _committee("C00000001", "Pipeline Safety Trust"),
            _committee("C00000002", "AMERICAN PHYSICAL THERAPY ASSOCIATION PHYSICAL THERAPY POLITICAL ACTION COMMITTEE"),
            _committee("C00030718", "NATIONAL ASSOCIATION OF REALTORS POLITICAL ACTION COMMITTEE"),
        ],
    )
    _write(
        inputs / "fec_committee_history.parquet",
        [
            _history("C00000002", "2026", "INTERNATIONAL BROTHERHOOD OF TEAMSTERS - DRIVE"),
            _history("C00030718", "2026", "NATIONAL ASSOCIATION OF REALTORS"),
        ],
    )
    built = build_org_committee_links(inputs)
    subject_path = write_fec_table(table, built, tmp_path / "links" / (table + ".parquet"))
    expected = {
        "American Physical Therapy Association": ("prefix", "medium", "differs"),
        "National Association of Realtors": ("core", "high", "agrees"),
        "Pipeline Safety Trust": ("exact", "high", "not_stated"),
    }
    stored = pq.read_table(subject_path)
    assert stored.schema.equals(policy.subject_schema)
    assert {row["organization"]: tuple(row[name] for name in returned) for row in stored.to_pylist()} == expected
    assert {row["organization"]: row["connected_organization_name"] for row in stored.to_pylist()} == {
        "American Physical Therapy Association": "INTERNATIONAL BROTHERHOOD OF TEAMSTERS - DRIVE",
        "National Association of Realtors": "NATIONAL ASSOCIATION OF REALTORS",
        "Pipeline Safety Trust": None,
    }

    with duckdb.connect() as con:
        con.from_parquet(str(subject_path)).create_view(table)
        view = install_relationship_views(con, [table])["org_identity_candidates"]
        assert (view["status"], view["metadata"]["rule_version"]) == ("available", "native-name-candidates/2")
        viewed = con.execute(
            "SELECT organization, match_method, confidence, sponsor_name_match FROM org_identity_candidates"
        ).fetchall()
        assert {row[0]: row[1:] for row in viewed} == expected


ACQUIRING_TABLES = ["fec_committees", "fec_candidate_history", "fec_committee_history"]


@pytest.mark.parametrize("table", ACQUIRING_TABLES)
def test_resolve_acquisition_storage_precedence_and_guards(tmp_path, monkeypatch, table):
    evidence = tmp_path / "evidence"
    opts: dict = {}
    assert resolve_acquisition(table, opts, evidence_dir=evidence) == {
        "route": "refresh",
        "capture_dir": str((evidence / "raw").resolve()),
    }
    assert opts["capture_dir"] == (evidence / "raw").resolve()

    monkeypatch.setenv("FEC_CAPTURE_DIR", str(tmp_path / "from-env"))
    opts = {}
    assert resolve_acquisition(table, opts, evidence_dir=evidence) == {
        "route": "refresh",
        "capture_dir": str((tmp_path / "from-env").resolve()),
    }

    opts = {"capture_dir": tmp_path / "chosen"}
    assert resolve_acquisition(table, opts, evidence_dir=evidence) == {
        "route": "refresh",
        "capture_dir": str((tmp_path / "chosen").resolve()),
    }

    monkeypatch.setenv("FEC_CAPTURE_DIR", "")
    opts = {}
    assert resolve_acquisition(table, opts, evidence_dir=evidence) == {
        "route": "refresh",
        "capture_dir": str((evidence / "raw").resolve()),
    }

    with pytest.raises(ValueError, match="inside the receipt bundle"):
        resolve_acquisition(
            table,
            {"capture_dir": tmp_path / "inside" / "raw"},
            evidence_dir=evidence,
            forbidden_dir=tmp_path / "inside",
        )


def test_selection_and_resume_routes_are_table_specific_and_name_their_originals(tmp_path):
    import hashlib

    selection = tmp_path / "attempt" / "selection.json"
    selection.parent.mkdir()
    selection.write_bytes(b'{"retained": "selection"}')
    resume = tmp_path / "committees-attempt"
    resume.mkdir()
    (resume / "checkpoint.json").write_text("{}")

    opts: dict = {"selection": selection}
    digest = "sha256:" + hashlib.sha256(selection.read_bytes()).hexdigest()
    assert resolve_acquisition("fec_candidate_history", opts, evidence_dir=tmp_path / "ev") == {
        "route": "selection",
        "selection": {"path": str(selection.resolve()), "sha256": digest},
    }
    assert opts == {"selection": selection.resolve()}

    opts = {"resume": resume}
    capture = (tmp_path / "ev" / "raw").resolve()
    assert resolve_acquisition("fec_committees", opts, evidence_dir=tmp_path / "ev") == {
        "route": "resume",
        "capture_dir": str(capture),
        "resume": str(resume.resolve()),
    }
    assert resolve_acquisition("fec_source_catalog", {}, evidence_dir=tmp_path / "ev") is None

    for table, options, match in (
        ("fec_committees", {"selection": selection}, "only the candidate and committee"),
        ("fec_source_catalog", {"selection": selection}, "only the candidate and committee"),
        ("fec_candidate_history", {"resume": resume}, "only a committee walk"),
        ("fec_committee_history", {"resume": resume}, "only a committee walk"),
        ("fec_candidate_history", {"selection": selection, "capture_dir": tmp_path}, "acquires nothing"),
        ("fec_committee_history", {"selection": selection, "evidence": object()}, "acquires nothing"),
        ("fec_candidate_history", {"selection": tmp_path / "nowhere.json"}, "missing or unreadable"),
        ("fec_committees", {"resume": tmp_path / "typo"}, "not a retained committee attempt"),
    ):
        with pytest.raises(ValueError, match=match):
            resolve_acquisition(table, dict(options), evidence_dir=tmp_path / "ev")


def test_committee_history_parent_restores_the_rows_its_builder_wrote(tmp_path, monkeypatch):
    """org-committee-links reads this parent through SelectedPriors, which refused it as undeclared (2026-10-05)."""
    from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors
    from spicy_regs.selected_generations import SelectedDataset, remember_selection

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    blank = dict.fromkeys(REGISTRY["fec_committee_history"]["input_fields"])
    written = [
        {**blank, "committee_id": "C00030718", "cycle": "2026", "name": "REALTORS PAC", "connected_organization_name": ""},
        {**blank, "committee_id": "C00030718", "cycle": "2024", "zip": "060111", "party": "Rep"},
    ]
    bundle = tmp_path / "bundle"
    with IdentityReceiptWriter(bundle, generation_id="g1", tables=["fec_committee_history", "fec_candidate_history"]) as writer:
        for row in written:
            writer.emit("fec_committee_history", row, input_witness=WITNESS)
        candidate = dict.fromkeys(REGISTRY["fec_candidate_history"]["input_fields"])
        candidate.update({key: "2024" if key == "cycle" else key for key in REGISTRY["fec_candidate_history"]["identity_fields"]})
        writer.emit("fec_candidate_history", candidate, input_witness=WITNESS)
    published = pq.read_table(bundle / "fec_committee_history.parquet")
    assert published["cycle"].to_pylist() == [2026, 2024]
    # The published party is folded; the restored parent below is the FEC's own spelling.
    assert published["party"].to_pylist() == [None, "REP"]
    remember_selection(tmp_path, [
        SelectedDataset(name, (bundle / (name + ".parquet"),), bundle / "etl_receipts.parquet", "g1")
        for name in ("fec_committee_history", "fec_candidate_history")
    ])
    priors = SelectedPriors(tmp_path / "selected", root=tmp_path, public_url="")
    restored = pq.read_table(priors.get("fec_committee_history"))
    assert restored.to_pylist() == written
    assert set(map(str, restored.schema.types)) == {"string"}
    # A parent with no declared reconstruction still refuses rather than hand a reader converted values.
    with pytest.raises(ValueError, match="No processing reconstruction declared for fec_candidate_history"):
        priors.get("fec_candidate_history")


def test_registration_statements_publish_the_source_namespace_that_tells_form_1_from_form_2(tmp_path):
    """Owner decision 2026-10-05: source_namespace is a subject column where its published value varies.

    Statements of organization (Form 1) and of candidacy (Form 2) share this table. The rows come from the real
    registry mapper, and the pair restores every field it wrote.
    """
    import duckdb
    import pyarrow as pa

    from spicy_regs.etl_receipts import decode_exact_json
    from spicy_regs.fec_receipt_adapter import ReceiptAdapter
    from spicy_regs.transforms import fec_identity_observations as identity
    from spicy_regs.transforms.fec_identity_receipts import dataset_policy
    from tests.test_fec_identity_observations import SELECTION, registry

    table = identity.STATEMENTS
    policy = dataset_policy(table)
    assert policy.subject_schema.field("source_namespace").type == pa.string()
    assert "source_namespace" not in policy.receipt_fields
    # fec_filings is not on the list: every published row there is fec-openfec-file-number, kept in the receipt.
    filings = dataset_policy(identity.FILINGS)
    assert "source_namespace" not in filings.receipt_fields and "source_namespace" in filings.subject_schema.names

    built = []
    for ordinal, mapping in enumerate((identity.FORM1, identity.FORM2)):
        source = registry(mapping)
        record = f"row/{ordinal}"
        locator = {**json.loads(source["source_locator_json"]), "source_record_id": record, "ordinal": ordinal}
        source.update(source_record_id=record, source_locator_json=json.dumps(locator))
        built.append(identity.map_registry(source, SELECTION, mapping)[0])
    expected = {built[0]["record_id"]: "fec-bulk-form1", built[1]["record_id"]: "fec-bulk-form2"}
    assert len(expected) == 2 and {row["record_id"]: row["source_namespace"] for row in built} == expected

    output = tmp_path / "statements"
    with IdentityReceiptWriter(output, generation_id="g1", tables=[table]) as writer:
        for row in built:
            writer.emit(table, row, input_witness=WITNESS)
    stored = pq.read_table(output / (table + ".parquet"))
    assert stored.schema.equals(policy.subject_schema)
    assert dict(zip(stored["record_id"].to_pylist(), stored["source_namespace"].to_pylist())) == expected
    receipts = pq.read_table(output / "etl_receipts.parquet").to_pylist()
    assert [receipt["outcome"] for receipt in receipts] == ["accepted"] * 2
    # Once: the receipt binds the subject row by version and does not hold a second copy of the value.
    assert all("source_namespace" not in decode_exact_json(receipt["processing_json"]) for receipt in receipts)

    fields = REGISTRY[table]["input_fields"]
    restored = [
        {name: row["conversion_inputs"][name] if name in row["conversion_inputs"] else row[name] for name in fields}
        for row in read_identity_rows(output, table, generation_id="g1")
    ]
    by_id = {row["record_id"]: row for row in built}
    assert {row["record_id"]: row for row in restored} == {key: {name: row.get(name) for name in fields} for key, row in by_id.items()}

    # The serving adapter restores the processing relation with the value read once, from the subject.
    selected = {table: {"subjects": [str(output / (table + ".parquet"))], "receipts": str(output / "etl_receipts.parquet"),
                        "generation_id": "g1"}}
    with duckdb.connect() as con:
        relation = ReceiptAdapter(con, {"families": {}}, "unused", local_native=selected).restore(table)
        assert [r[0] for r in con.execute(f'DESCRIBE "{relation}"').fetchall()].count("source_namespace") == 1
        assert dict(con.execute(f'SELECT record_id, source_namespace FROM "{relation}"').fetchall()) == expected

    # A changed namespace no longer joins its receipt.
    changed = stored.to_pylist()
    changed[0]["source_namespace"] = "changed"
    pq.write_table(pa.Table.from_pylist(changed, schema=stored.schema), output / (table + ".parquet"))
    with pytest.raises(ValueError, match="subject receipt"):
        list(read_identity_rows(output, table, generation_id="g1"))


def test_a_changed_committee_references_its_predecessor_without_copying_its_history(tmp_path):
    from spicy_regs.etl_receipts import decode_exact_json
    from spicy_regs.transforms.build_fec_committees import _shape

    table = "fec_committees"
    first = {"committee_id": "C00000001", "cycles": [2024], "candidate_ids": None, "first_file_date": "2024-01-02"}
    with IdentityReceiptWriter(tmp_path / "g1", generation_id="g1", tables=[table]) as writer:
        writer.emit(table, _shape(first), input_witness=WITNESS)
    previous = tmp_path / "g1"
    for generation in ("g2", "g3", "g4"):
        changed = _shape({**first, "first_file_date": "2024-02-0" + generation[-1]})
        with IdentityReceiptWriter(tmp_path / generation, generation_id=generation, tables=[table],
                                   prior_receipts=[previous / "etl_receipts.parquet"]) as writer:
            writer.emit(table, changed, input_witness=WITNESS)
        [prior] = pq.read_table(previous / "etl_receipts.parquet").to_pylist()
        [current] = pq.read_table(tmp_path / generation / "etl_receipts.parquet").to_pylist()
        diagnostics = decode_exact_json(current["diagnostic_json"])
        assert diagnostics["prior_receipt"]["receipt_id"] == prior["receipt_id"]
        assert "prior_receipts" not in diagnostics and "retained_processing" not in diagnostics
        assert current["witnesses"] == [WITNESS]  # a refresh does not accumulate earlier witnesses
        previous = tmp_path / generation


def test_a_writer_carrying_prior_receipts_cannot_emit_a_refusal(tmp_path):
    """FEC refusals have no identity, so a carried refusal could never be retired once its row is fixed."""
    from spicy_regs.transforms.build_fec_committees import _shape

    table = "fec_committees"
    row = _shape({"committee_id": "C00000001", "cycles": [2024], "candidate_ids": None, "first_file_date": "2024-01-02"})
    with IdentityReceiptWriter(tmp_path / "g1", generation_id="g1", tables=[table]) as writer:
        writer.emit(table, row, input_witness=WITNESS)
    with pytest.raises(ValueError, match="cannot emit a refusal"):
        with IdentityReceiptWriter(tmp_path / "g2", generation_id="g2", tables=[table],
                                   prior_receipts=[tmp_path / "g1" / "etl_receipts.parquet"]) as writer:
            writer.emit(table, row, input_witness=WITNESS, outcome="refused")
    assert not (tmp_path / "g2").exists()
