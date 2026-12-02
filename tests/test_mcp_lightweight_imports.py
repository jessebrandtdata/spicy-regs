"""Serving helpers must import without optional source-processing packages."""

import subprocess
import sys


def test_serving_helpers_import_without_source_dependencies():
    program = '''
import importlib.abc
import sys

class BlockSourceDependencies(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pyarrow', 'polars', 'spicy_docs', 'refspec'}:
            raise AssertionError(f'Optional source dependency imported: {fullname}')
        return None

sys.meta_path.insert(0, BlockSourceDependencies())
from spicy_regs import acquisition_queue, citation_resolution, relationship_views
from spicy_regs.relationship_views import fec_typed
assert fec_typed.INDIVIDUAL_SNAPSHOT_POLICY
from spicy_regs.identifiers import action_evidence_rin, normalize_rin
assert normalize_rin(' 0648-ac64 ') == '0648-AC64'
assert action_evidence_rin('0648-XC39') is None
assert citation_resolution.normalize_rin is normalize_rin
assert "act_relative" in citation_resolution.ENGINE_BULK_CITATION_KINDS
assert "usc_section:*" in citation_resolution.ENGINE_CITED_REFERENCE_COVERAGE
assert citation_resolution.selector_to_resolution_occurrence("usc_section:42-7411(d)")["target_key"] == "42-7411"
assert citation_resolution.selector_to_resolution_occurrence("act_relative:clean air act:111(d)")["section"] == "111"
assert acquisition_queue.QUEUE_RULE
assert relationship_views.install_relationship_views
from spicy_regs import mcp_server
from spicy_regs import refspec_tools
assert refspec_tools.explain_identifier("42 CFR 483.35")["kind"] == "cfr"
assert len(mcp_server.FEC_QUALIFIED_VIEWS) == 71
assert not any(name.startswith("spicy_regs.transforms") for name in sys.modules)
assert 'spicy_regs.ontology' not in sys.modules
from spicy_regs.vocabulary_mapping import lookup_agency
assert lookup_agency('regulations.gov:agency', 'OPM')['status'] == 'reviewed_mapping'
assert lookup_agency('regulations.gov:agency', 'ARCTICGAS')['abstentions']
assert lookup_agency('federal_register_agency', '559')['registry_evidence']['current_lineage']['code'] == 'CMS'
assert 'spicy_regs.ontology.common' not in sys.modules
'''
    result = subprocess.run([sys.executable, '-c', program], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_existing_identifier_imports_remain_the_same_functions():
    from spicy_regs import identifiers
    from spicy_regs.ontology import citations

    assert citations.normalize_rin is identifiers.normalize_rin
    assert citations.action_evidence_rin is identifiers.action_evidence_rin


def test_importing_source_evidence_loads_no_spicy_docs_modules():
    """Importing spicy_regs.source_evidence in a fresh process does not eagerly load spicy_docs modules (ss-5tt8)."""
    code = (
        "import sys, spicy_regs.source_evidence; "
        "loaded = sorted(n for n in sys.modules if n == 'spicy_docs' or n.startswith('spicy_docs.')); "
        "assert not loaded, f'unexpected spicy_docs modules loaded: {loaded}'"
    )
    subprocess.run([sys.executable, "-c", code], check=True)
