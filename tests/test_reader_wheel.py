"""The pinned reader wheel is the one its receipt records, and its raw archive keeps exact originals."""

import gzip
import hashlib
import json
import re
import tomllib
import zipfile
from email.parser import BytesParser
from pathlib import Path

import pytest
from spicy_docs.storage.publication import ImmutablePublicationError
from spicy_docs.storage.raw_archive import CentralRawArchiveStore


def test_pinned_reader_wheel_matches_its_receipt():
    """`uv sync --frozen` already holds the wheel to the lock's hash; this holds the receipt to the wheel."""
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    wheel = root / project["tool"]["uv"]["sources"]["spicy-docs"]["path"]
    version = wheel.name.removeprefix("spicy_docs-").removesuffix("-py3-none-any.whl")
    # The reviewed Word build joins the existing reader and House feed build families.
    pattern = r"\d+\.\d+\.\d+(?:\+(?:readers\.\d{8}\.\d+(?:\.housefeed\.\d+)?|word\.\d{8}\.\d+))?"
    assert re.fullmatch(pattern, version), version
    receipt = json.loads((root / f"vendor/spicy_docs-{version}.json").read_text())
    assert receipt["filename"] == wheel.name and receipt["version"] == version
    assert receipt["byte_size"] == wheel.stat().st_size
    assert hashlib.sha256(wheel.read_bytes()).hexdigest() == receipt["sha256"]
    with zipfile.ZipFile(wheel) as archive:
        assert {"spicy_docs/storage/raw_archive.py", "spicy_docs/reading/refusals.py"} <= set(archive.namelist())
        metadata = BytesParser().parsebytes(archive.read(f"spicy_docs-{version}.dist-info/METADATA"))
        assert metadata["Name"] == "spicy-docs" and metadata["Version"] == version


def test_pinned_rulespec_wheel_matches_its_receipt_and_reader_dependency():
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    sources = project["tool"]["uv"]["sources"]
    wheel = root / sources["rulespec-artifacts"]["path"]
    version = wheel.name.removeprefix("rulespec_artifacts-").removesuffix("-py3-none-any.whl")
    receipt = json.loads((root / f"vendor/rulespec_artifacts-{version}.json").read_text())
    assert (receipt["filename"], receipt["version"]) == (wheel.name, version)
    assert (receipt["byte_size"], receipt["sha256"]) == (wheel.stat().st_size, hashlib.sha256(wheel.read_bytes()).hexdigest())
    with zipfile.ZipFile(root / sources["spicy-docs"]["path"]) as docs:
        metadata = BytesParser().parsebytes(docs.read(next(n for n in docs.namelist() if n.endswith(".dist-info/METADATA"))))
    assert f"rulespec-artifacts=={version}" in (metadata.get_all("Requires-Dist") or [])


def test_pinned_citations_wheel_is_zero_dep_and_matches_reader_dependency():
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    sources = project["tool"]["uv"]["sources"]
    cit_wheel = root / sources["spicy-docs-citations"]["path"]
    cit_version = cit_wheel.name.removeprefix("spicy_docs_citations-").removesuffix("-py3-none-any.whl")
    assert re.fullmatch(r"1\.2\.3(?:\+ss\.kew8\.\d{8}\.\d+)?", cit_version), cit_version
    if "+" in cit_version:
        receipt = json.loads((root / f"vendor/spicy_docs_citations-{cit_version}.json").read_text())
        assert (receipt["package"], receipt["version"], receipt["filename"]) == (
            "spicy-docs-citations",
            cit_version,
            cit_wheel.name,
        )
        assert receipt["byte_size"] == cit_wheel.stat().st_size
        assert hashlib.sha256(cit_wheel.read_bytes()).hexdigest() == receipt["wheel_sha256"]
    with zipfile.ZipFile(cit_wheel) as archive:
        cit_meta = BytesParser().parsebytes(
            archive.read(f"spicy_docs_citations-{cit_version}.dist-info/METADATA")
        )
        assert cit_meta["Name"] == "spicy-docs-citations" and cit_meta["Version"] == cit_version
        assert (cit_meta.get_all("Requires-Dist") or []) == []
        assert "spicy_docs_citations/engine_evidence.py" in set(archive.namelist())
    with zipfile.ZipFile(root / sources["spicy-docs"]["path"]) as docs:
        docs_meta = BytesParser().parsebytes(
            docs.read(next(n for n in docs.namelist() if n.endswith(".dist-info/METADATA")))
        )
    base_version = cit_version.partition("+")[0]
    requires = docs_meta.get_all("Requires-Dist") or []
    assert f"spicy-docs-citations=={cit_version}" in requires or f"spicy-docs-citations=={base_version}" in requires


@pytest.mark.parametrize("existing", [None, "raw", "gzip"])
def test_stream_capture_reuses_exact_original_without_duplicate_wrapper(tmp_path, existing):
    body = b"publisher bytes\r\n\x00" * 20
    digest = hashlib.sha256(body).hexdigest()
    store = CentralRawArchiveStore(tmp_path)
    original = tmp_path / "objects/sha256" / digest[:2] / digest
    if existing is not None:
        original = original.with_suffix(".gz") if existing == "gzip" else original
        original.parent.mkdir(parents=True)
        original.write_bytes(gzip.compress(body, mtime=0) if existing == "gzip" else body)
    result = store.put_stream(iter([body[:20], body[20:]]), max_bytes=len(body))
    assert result.blob_ref == "sha256:" + digest
    assert result.byte_size == len(body) and result.reused == (existing is not None)
    assert [path for path in (tmp_path / "objects").rglob("*") if path.is_file()] == [original]
    with store.open(result.blob_ref) as stream:
        assert stream.read() == body


@pytest.mark.parametrize("failure", ["overflow", "interrupted"])
def test_stream_failure_publishes_no_partial_original(tmp_path, failure):
    store = CentralRawArchiveStore(tmp_path)

    def chunks():
        yield b"first"
        if failure == "interrupted":
            raise OSError("source interrupted")
        yield b"beyond limit"

    error = OSError if failure == "interrupted" else ImmutablePublicationError
    with pytest.raises(error):
        store.put_stream(chunks(), max_bytes=5)
    assert not [path for path in tmp_path.rglob("*") if path.is_file()]
