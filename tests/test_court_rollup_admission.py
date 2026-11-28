"""Court runners admit native schemas, with source evidence beside the receipt-free tables."""
import importlib

import pytest

from spicy_regs.generations import verify_generation


@pytest.mark.parametrize('module_name,class_name', [('courtlistener', 'CourtListenerRollup'),
                                                    ('court_citations', 'CourtCitationsRollup'),
                                                    ('court_opinions', 'CourtOpinionsRollup'),
                                                    ('court_opinion_clusters', 'CourtOpinionClustersRollup')])
def test_the_court_runners_admit_their_tables_with_no_receipts(tmp_path, monkeypatch, module_name, class_name):
    """Their policies are marked retired (ss-vse3): a plain generation, evidence beside it, no receipt member."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.court_subjects import SUBJECT_SCHEMAS
    from spicy_regs.subject_catalog import retired_receipt_datasets

    monkeypatch.delenv('R2_PUBLIC_URL', raising=False)
    monkeypatch.setenv('SPICYGOV_RAW_ROOT', str(tmp_path / 'raw'))
    module = importlib.import_module('spicy_regs.pipelines.rollups.' + module_name)
    cls = getattr(module, class_name)
    names = [key.removesuffix('.parquet') for key in (cls.outputs or (cls.output,))]
    assert set(names) <= retired_receipt_datasets()

    def build(self, output):
        assert self.source_evidence is not None
        paths = []
        for name in names:
            path = output / (name + '.parquet')
            pq.write_table(pa.Table.from_pylist([], schema=SUBJECT_SCHEMAS[name]), path)
            paths.append(path)
        return tuple(paths) if len(paths) > 1 else paths[0]

    monkeypatch.setattr(cls, 'build', build)
    cls(output_dir=tmp_path, skip_upload=True).run()
    generation, = (tmp_path / 'generations').iterdir()
    artifact = verify_generation(generation)
    assert 'etlReceipts' not in artifact.root['spec']
    assert set(artifact.root['spec']['tables']) == {name + '.parquet' for name in names}
    assert not (generation / 'etl_receipts.parquet').exists()
    assert [item['role'] for item in artifact.root['inputs']] == ['source-evidence']
