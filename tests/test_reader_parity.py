"""Non-assert consumer-gate parity tests for maintained spicy-docs readers (ss-pr7y)."""

from __future__ import annotations

import ast
from collections.abc import Mapping
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys

import pytest

from spicy_regs import local_publication, reader_parity
from spicy_regs.parquet_rows import write_rows
from spicy_regs.reader_parity import (
    ConsumerParityError,
    default_table_metadata,
    registered_reader_specs,
    specs_for_family,
    verify_reader_table_parity,
    verify_registered_reader_parity,
)


def _spec_by_table(table: str):
    return next(spec for spec in registered_reader_specs() if spec.table == table)


def _mutable_metadata(table: str) -> dict[str, dict]:
    base = default_table_metadata()
    return {table: dict(base[table])}


def _resolve_mapping(spec) -> dict[str, str]:
    return dict(spec.field_mapping if isinstance(spec.field_mapping, Mapping) else spec.field_mapping())


def _resolve_exclusions(spec) -> dict[str, str]:
    return dict(spec.exclusions if isinstance(spec.exclusions, Mapping) else spec.exclusions())


def test_reader_parity_module_contains_no_assert_statements():
    tree = ast.parse(Path(reader_parity.__file__).read_text(encoding="utf-8"))
    assert not [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Assert)]


def test_all_registered_reader_specs_pass_parity():
    assert all(spec.declared_identity_columns is not None for spec in registered_reader_specs())
    checked = verify_registered_reader_parity()
    assert {
        "federal_register_documents",
        "federal_register_agencies",
        "federal_register_cfr_references",
        "federal_register",
        "unified_agenda",
        "executive_disclosure_facts",
        "executive_disclosure_transactions",
        "house_disclosure_filings",
        "senate_disclosure_transactions",
        "fara_registrants",
        "fara_foreign_principals",
        "fara_filings",
        "fara_short_forms",
        "fjc_judges",
        "fjc_appointments",
        "fjc_service_terms",
    } <= set(checked)


def test_federal_register_layer1_child_schemas_reject_unmapped_reader_fields(monkeypatch):
    from spicy_docs.sources.federal_register import native as fr_native
    from spicy_regs.transforms import federal_register_layer1 as fr1

    monkeypatch.setattr(fr_native, "_AGENCY_FIELDS", fr_native._AGENCY_FIELDS | {"short_name"})
    with pytest.raises(ValueError, match="agency reader fields differ"):
        fr1.agencies_schema()

    monkeypatch.setattr(fr_native, "_CFR_REFERENCE_FIELDS", fr_native._CFR_REFERENCE_FIELDS | {"section"})
    with pytest.raises(ValueError, match="CFR reader fields differ"):
        fr1.cfr_references_schema()


@pytest.mark.parametrize(
    "table",
    [
        "federal_register",
        "unified_agenda",
        "executive_disclosure_facts",
        "house_disclosure_filings",
        "senate_disclosure_transactions",
        "fara_registrants",
        "fjc_judges",
    ],
)
def test_planted_missing_reader_field_and_dropped_emitted_column_fail(table):
    spec = _spec_by_table(table)
    metadata = _mutable_metadata(table)
    expanded_reader = tuple(spec.reader_fields()) + ("NEW_UPSTREAM_FIELD",)
    broken_reader = replace(spec, reader_fields=lambda: expanded_reader)
    with pytest.raises(ConsumerParityError, match="NEW_UPSTREAM_FIELD"):
        verify_reader_table_parity(broken_reader, metadata=metadata)

    first_mapped_target = next(iter(_resolve_mapping(spec).values()))
    reduced_emitted = tuple(col for col in spec.emitted_columns() if col != first_mapped_target)
    with pytest.raises(ConsumerParityError, match=first_mapped_target):
        verify_reader_table_parity(spec, metadata=metadata, emitted_columns=reduced_emitted)


@pytest.mark.parametrize(
    ("table", "bad_identity"),
    [
        ("unified_agenda", ["rin"]),
        ("federal_register", ["document_number"]),
        ("federal_register", ["publication_date", "document_number"]),
        ("senate_disclosure_transactions", ["filing_year", "report_id"]),
        ("fjc_appointments", ["snapshot_id", "nid"]),
    ],
)
def test_planted_wrong_identity_key_fails_metadata_and_declared_checks(table, bad_identity, monkeypatch):
    spec = _spec_by_table(table)
    metadata = _mutable_metadata(table)
    metadata[table]["identity_columns"] = bad_identity
    with pytest.raises(ConsumerParityError, match="identity_columns"):
        verify_reader_table_parity(spec, metadata=metadata)

    clean_metadata = _mutable_metadata(table)
    with pytest.raises(ConsumerParityError, match="declared consumer identity keys"):
        verify_reader_table_parity(spec, metadata=clean_metadata, declared_identity_columns=tuple(bad_identity))

    if table == "senate_disclosure_transactions":
        from spicy_regs import data_dictionary

        descriptions = {k: dict(v) for k, v in data_dictionary.load_descriptions().items()}
        descriptions[table]["identity_columns"] = bad_identity
        monkeypatch.setattr(data_dictionary, "load_descriptions", lambda: descriptions)
        with pytest.raises(ConsumerParityError, match="declared consumer identity keys"):
            verify_reader_table_parity(spec, metadata=clean_metadata)


def test_planted_identity_field_mapping_mismatch_fails():
    spec = _spec_by_table("senate_disclosure_transactions")
    metadata = _mutable_metadata("senate_disclosure_transactions")
    bad_mapping = _resolve_mapping(spec)
    bad_mapping["#"] = "row_position"
    broken = replace(spec, field_mapping=bad_mapping)
    with pytest.raises(ConsumerParityError, match="reader identity field '#'"):
        verify_reader_table_parity(broken, metadata=metadata)


@pytest.mark.parametrize(
    ("table", "excluded_field"),
    [
        ("unified_agenda", "ADDITIONAL_INFO"),
        ("federal_register", "full_text_xml_url"),
        ("fara_filings", "Registrant Name"),
    ],
)
def test_planted_stale_exclusion_blank_rationale_and_overlap_fail(table, excluded_field):
    spec = _spec_by_table(table)
    metadata = _mutable_metadata(table)

    trimmed_reader = tuple(field for field in spec.reader_fields() if field != excluded_field)
    stale_spec = replace(spec, reader_fields=lambda: trimmed_reader, field_mapping=_resolve_mapping(spec))
    with pytest.raises(ConsumerParityError, match=f"exclusions name stale fields.*{excluded_field}"):
        verify_reader_table_parity(stale_spec, metadata=metadata)

    blank_exclusions = _resolve_exclusions(spec)
    blank_exclusions[excluded_field] = "   "
    with pytest.raises(ConsumerParityError, match="non-blank rationales"):
        verify_reader_table_parity(replace(spec, exclusions=blank_exclusions), metadata=metadata)

    resolved_mapping = _resolve_mapping(spec)
    overlapping_mapping = dict(resolved_mapping)
    overlapping_mapping[excluded_field] = next(iter(resolved_mapping.values()))
    with pytest.raises(ConsumerParityError, match="both mapped and excluded"):
        verify_reader_table_parity(replace(spec, field_mapping=overlapping_mapping), metadata=metadata)


def _build_senate_generation(tmp_path: Path) -> Path:
    from spicy_regs.generations import build_generation
    from spicy_regs.schemas.senate_disclosures import SCHEMAS, TABLES
    from spicy_regs.source_evidence import CaptureEvidence

    table_dir = tmp_path / "tables"
    table_dir.mkdir()
    parquet_paths: list[Path] = []
    for table in TABLES:
        target = table_dir / f"{table}.parquet"
        write_rows([], target, SCHEMAS[table])
        parquet_paths.append(target)

    evidence = CaptureEvidence(tmp_path / "senate-build", "senate-disclosures")
    evidence.retain_bytes(b"senate disclosure test source", stage="fixture-original", raw_source=True)
    artifact_dir = tmp_path / "senate-generation"
    build_generation(
        artifact_dir,
        family="senate-disclosures",
        files=parquet_paths,
        expected_keys=[path.name for path in parquet_paths],
        inputs=evidence.inputs(),
    )
    evidence.finish()
    return artifact_dir


def test_local_publication_gate_verifies_wave_b_reader_parity_and_rejects_drift(tmp_path, monkeypatch):
    from spicy_docs.sources import senate_disclosures as senate_src

    assert specs_for_family("senate-disclosures")
    artifact_dir = _build_senate_generation(tmp_path)
    root = json.loads((artifact_dir / "artifact.json").read_text(encoding="utf-8"))

    summary = local_publication._verify_family_schemas(artifact_dir, "senate-disclosures", root)
    assert summary is not None
    assert summary["contract_id"] == "urn:spicy-regs:odcs:family:senate-disclosures"

    # Upstream reader adding an unmapped column fails the local publication consumer gate.
    monkeypatch.setattr(senate_src, "HEADERS", senate_src.HEADERS + ("Account Type",))
    with pytest.raises(local_publication.PublicationError, match="Account Type"):
        local_publication._verify_family_schemas(artifact_dir, "senate-disclosures", root)


def test_non_assert_parity_checks_and_failures_hold_under_python_dash_O(tmp_path):
    artifact_dir = _build_senate_generation(tmp_path)

    script = """
import json
from dataclasses import replace
from pathlib import Path
from spicy_docs.sources import senate_disclosures as senate_src
from spicy_regs import local_publication
from spicy_regs.reader_parity import (
    ConsumerParityError,
    default_table_metadata,
    registered_reader_specs,
    verify_reader_table_parity,
    verify_registered_reader_parity,
)

# Assert statements must be stripped under -O; parity checks must still execute and fail cleanly.
assert False, "assert statements were NOT stripped by -O"

verify_registered_reader_parity()
specs = {spec.table: spec for spec in registered_reader_specs()}
meta = default_table_metadata()

# 1. Missing reader field beyond FR (Unified Agenda)
ua = specs["unified_agenda"]
try:
    verify_reader_table_parity(
        replace(ua, reader_fields=lambda: tuple(ua.reader_fields()) + ("NEW_FIELD",)),
        metadata={ua.table: dict(meta[ua.table])},
    )
    raise SystemExit("expected missing reader field failure")
except ConsumerParityError:
    pass

# 2. Wrong identity key (Senate disclosures)
sd = specs["senate_disclosure_transactions"]
bad_meta = dict(meta[sd.table])
bad_meta["identity_columns"] = ["filing_year", "report_id"]
try:
    verify_reader_table_parity(sd, metadata={sd.table: bad_meta})
    raise SystemExit("expected wrong identity key failure")
except ConsumerParityError:
    pass

# 3. Stale exclusion (FARA filings)
fara = specs["fara_filings"]
try:
    verify_reader_table_parity(
        replace(fara, reader_fields=lambda: tuple(f for f in fara.reader_fields() if f != "Registrant Name")),
        metadata={fara.table: dict(meta[fara.table])},
    )
    raise SystemExit("expected stale exclusion failure")
except ConsumerParityError:
    pass

# 4. Local publication gate also enforces reader parity under -O
artifact_dir = Path(%r)
root = json.loads((artifact_dir / "artifact.json").read_text(encoding="utf-8"))
summary = local_publication._verify_family_schemas(artifact_dir, "senate-disclosures", root)
if summary is None or summary["contract_id"] != "urn:spicy-regs:odcs:family:senate-disclosures":
    raise SystemExit("expected Senate disclosures ODCS parity summary")
senate_src.HEADERS = senate_src.HEADERS + ("Account Type",)
try:
    local_publication._verify_family_schemas(artifact_dir, "senate-disclosures", root)
    raise SystemExit("expected PublicationError under -O")
except local_publication.PublicationError:
    pass
""" % str(artifact_dir)

    for flags in ([], ["-O"]):
        result = subprocess.run([sys.executable, *flags, "-c", script if flags == ["-O"] else script.replace('assert False, "assert statements were NOT stripped by -O"', "")],
                                capture_output=True, text=True, timeout=90)
        assert result.returncode == 0, f"flags={flags}\nstdout={result.stdout}\nstderr={result.stderr}"


def test_unrelated_local_families_never_import_spicy_docs(tmp_path):
    import pyarrow as pa

    from spicy_regs.generations import build_generation
    from spicy_regs.source_evidence import CaptureEvidence
    from spicy_regs.transforms.build_census_acs import SCHEMAS as CENSUS_SCHEMAS

    def make_generation(family: str, table_schemas: dict[str, pa.Schema]) -> Path:
        table_dir = tmp_path / f"{family}-tables"
        table_dir.mkdir()
        files: list[Path] = []
        for table, schema in table_schemas.items():
            target = table_dir / f"{table}.parquet"
            write_rows([], target, schema)
            files.append(target)
        evidence = CaptureEvidence(tmp_path / f"{family}-build", family)
        evidence.retain_bytes(b"fixture original", stage="fixture-original", raw_source=True)
        artifact_dir = tmp_path / f"{family}-gen"
        build_generation(
            artifact_dir,
            family=family,
            files=files,
            expected_keys=[path.name for path in files],
            inputs=evidence.inputs(),
        )
        evidence.finish()
        return artifact_dir

    census_dir = make_generation("census-acs", CENSUS_SCHEMAS)
    irs_schemas = local_publication._family_schemas("irs-form990")
    if irs_schemas is None:
        raise AssertionError("expected irs-form990 declared schemas")
    irs_dir = make_generation("irs-form990", irs_schemas)

    script = """
import importlib.abc
import json
import sys
from pathlib import Path

class BlockSpicyDocs(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] == "spicy_docs":
            raise AssertionError(f"Unexpected spicy_docs import: {fullname}")
        return None

sys.meta_path.insert(0, BlockSpicyDocs())

from spicy_regs import local_publication, reader_parity

if reader_parity.specs_for_family("census-acs") != () or reader_parity.specs_for_family("irs-form990") != ():
    raise SystemExit("unexpected reader specs for non-spicy-docs families")
if reader_parity.verify_family_reader_parity("census-acs") != () or reader_parity.verify_family_reader_parity("irs-form990") != ():
    raise SystemExit("unexpected parity output for non-spicy-docs families")

census_dir = Path(%r)
census_root = json.loads((census_dir / "artifact.json").read_text(encoding="utf-8"))
local_publication._verify_family_schemas(census_dir, "census-acs", census_root)

irs_dir = Path(%r)
irs_root = json.loads((irs_dir / "artifact.json").read_text(encoding="utf-8"))
summary = local_publication._verify_family_schemas(irs_dir, "irs-form990", irs_root)
if summary is None or summary["contract_id"] != "urn:spicy-regs:odcs:family:irs-form990":
    raise SystemExit("expected IRS Form 990 ODCS parity summary")
if "spicy_docs" in sys.modules:
    raise SystemExit("spicy_docs was imported for unrelated families")
""" % (str(census_dir), str(irs_dir))

    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
