"""Rollup pipeline: amendments.parquet (Congress.gov amendment list route)."""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import make_rollup_app
from spicy_regs.pipelines.rollups.subject_receipts import SubjectTableRollup
from spicy_regs.transforms.build_amendments import build_amendments


class AmendmentsRollup(SubjectTableRollup):
    """Congressional amendments ingested from the Congress.gov v3 API (api.data.gov key)."""

    name: ClassVar[str] = "amendments"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = "amendments.parquet"

    retain_source_evidence: ClassVar[bool] = True

    def build(self, output_dir: Path) -> Path:
        return self.build_tables(output_dir, build_amendments, evidence=self.source_evidence)


app = make_rollup_app(AmendmentsRollup)

if __name__ == "__main__":
    app()
