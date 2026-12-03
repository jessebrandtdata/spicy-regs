"""Code closure and package tree hashing share package-data and alias boundaries (ss-5tt8)."""

from pathlib import Path
import shutil

from spicy_regs import code_closure, generations


def _installed_copy(tmp_path, monkeypatch, package):
    """This process's ``package`` as a separate tree the closure reads, so one file can change without touching it."""
    real = code_closure._root
    copy = tmp_path / "installed" / package
    shutil.copytree(real(package), copy, ignore=shutil.ignore_patterns("__pycache__"))
    monkeypatch.setattr(code_closure, "_root", lambda name: copy if name == package else real(name))
    return copy


def test_package_tree_and_code_closure_agree_on_package_data_files(tmp_path, monkeypatch):
    """generations._package_tree and code_closure._data_files share one package data-file boundary (ss-5tt8)."""
    copy = _installed_copy(tmp_path, monkeypatch, "spicy_regs")
    monkeypatch.setattr(generations, "__file__", str(copy / "generations.py"))

    before_tree = generations._package_tree(copy)
    before_identity = generations.validation_identity()["spicy_regs"]
    before_data = code_closure._data_files()
    assert before_tree == before_identity

    # Ignored bytecode / cache files do not affect either authority.
    pycache = copy / "__pycache__"
    pycache.mkdir(exist_ok=True)
    (pycache / "cached.sql").write_text("SELECT 1;\n")
    (copy / "orphan.pyc").write_bytes(b"bytecode")
    assert generations._package_tree(copy) == before_tree
    assert code_closure._data_files() == before_data

    # Non-.py/.pyc package data files (.sql, .txt) move both validation_identity() and code_closure._data_files().
    sql_file = copy / "schema.sql"
    sql_file.write_text("SELECT 1;\n")
    after_sql_tree = generations._package_tree(copy)
    after_sql_identity = generations.validation_identity()["spicy_regs"]
    after_sql_data = code_closure._data_files()
    assert after_sql_tree == after_sql_identity != before_tree
    assert "spicy_regs/schema.sql" in after_sql_data

    sql_file.write_text("SELECT 2;\n")
    assert generations.validation_identity()["spicy_regs"] != after_sql_identity
    assert code_closure._data_files()["spicy_regs/schema.sql"] != after_sql_data["spicy_regs/schema.sql"]


def test_code_closure_seals_reexported_first_party_modules_and_handles_external_aliases(tmp_path, monkeypatch):
    """Re-exported modules like citation_grammar seal their owning ROOTS package; outside aliases stay distributions."""
    import hashlib
    import sys
    import types
    import yaml
    import spicy_docs.interpretation.citation_grammar as citation_grammar
    import spicy_docs_citations.authority as authority

    assert citation_grammar is authority
    recorded = code_closure.record()
    expected = "sha256:" + hashlib.sha256(Path(authority.__file__).read_bytes()).hexdigest()
    assert recorded["modules"]["spicy_docs_citations/authority.py"] == expected
    assert code_closure.differences(recorded) == []

    with monkeypatch.context() as scoped:
        copy = _installed_copy(tmp_path, scoped, "spicy_docs_citations")
        assert code_closure.differences(recorded) == []
        (copy / "authority.py").write_text((copy / "authority.py").read_text() + "\n# changed\n")
        assert "module spicy_docs_citations/authority.py" in code_closure.differences(recorded)

    monkeypatch.setitem(
        sys.modules,
        "spicy_docs._test_outside_alias",
        types.SimpleNamespace(__name__=yaml.__name__, __file__=yaml.__file__),
    )
    with_outside = code_closure.record()
    assert not any(key.endswith("yaml/__init__.py") for key in with_outside["modules"])
    assert with_outside["modules"]["spicy_docs_citations/authority.py"] == expected
    assert "PyYAML" in with_outside["distributions"]
