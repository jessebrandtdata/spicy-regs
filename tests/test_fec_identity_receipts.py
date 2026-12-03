"""Active FEC identity policy, acquisition routing, and SelectedPriors restoration tests."""

import hashlib

import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.build_fec_identity_rollup import resolve_acquisition
from spicy_regs.transforms.fec_identity_context_fields import REGISTRY
from tests.fec_receipt_fixtures import IdentityReceiptWriter, WITNESS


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
    assert published["party"].to_pylist() == [None, "REP"]
    remember_selection(tmp_path, [
        SelectedDataset(name, (bundle / (name + ".parquet"),), bundle / "etl_receipts.parquet", "g1")
        for name in ("fec_committee_history", "fec_candidate_history")
    ])
    priors = SelectedPriors(tmp_path / "selected", root=tmp_path, public_url="")
    restored = pq.read_table(priors.get("fec_committee_history"))
    assert restored.to_pylist() == written
    assert set(map(str, restored.schema.types)) == {"string"}
    with pytest.raises(ValueError, match="No processing reconstruction declared for fec_candidate_history"):
        priors.get("fec_candidate_history")
