"""Rollup pipeline: court_docket_groups.parquet, which published court_dockets rows are records of one case.

Run on demand from a machine whose raw archive holds a CourtListener ``dockets-<date>.csv.bz2`` export, named by its
SHA-256 (``--native-sha256``; about 5 GB each), so it has no schedule or workflow. ``court_dockets.parquet`` is
primed from its managed family and recorded as this generation's parent, at the bytes the build read; the edition is
recorded with the build. Publishing goes through the standard generation writer with ``--no-skip-upload``.
"""

import re
from pathlib import Path
from typing import ClassVar

from cyclopts import App
from dotenv import load_dotenv

from spicy_regs.pipelines.raw_releases import open_raw, raw_original
from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.transforms.build_court_docket_groups import RULE_VERSION, build_court_docket_groups


class CourtDocketGroupsRollup(RollupPipeline):
    """Same-case groups over the published court_dockets, from a local native bulk edition."""

    name: ClassVar[str] = "court-docket-groups"
    inputs: ClassVar[tuple[str, ...]] = ("court_dockets.parquet",)
    output: ClassVar[str] = "court_docket_groups.parquet"
    retain_source_evidence: ClassVar[bool] = True

    def __init__(
        self,
        *,
        native_sha256: str,
        edition: str,
        output_dir: Path | None = None,
        skip_upload: bool = True,
        resume: bool = False,
        require_resume_candidate: bool = False,
        archive_root: Path | None = None,
    ):
        super().__init__(
            output_dir=output_dir,
            skip_upload=skip_upload,
            resume=resume,
            require_resume_candidate=require_resume_candidate,
        )
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", edition):
            raise ValueError(f"edition must be the bulk edition's date, YYYY-MM-DD: {edition!r}")
        self.native_sha256 = "sha256:" + native_sha256.removeprefix("sha256:").strip().lower()
        self.archive_root = archive_root
        self.edition = edition

    def invocation_scope(self) -> dict:
        scope = super().invocation_scope()
        scope["court_docket_groups"] = {
            "native_sha256": self.native_sha256,
            "edition": self.edition,
        }
        return scope

    def build(self, output_dir: Path) -> Path:
        # Verify the retained original only after the runner checks the live receipt pin.
        native_file = raw_original(open_raw(self.archive_root), self.native_sha256, None)
        if self.source_evidence is not None:
            self.source_evidence.event(
                "court-docket-groups-source", native_sha256=self.native_sha256,
                edition=self.edition, rule_version=RULE_VERSION,
            )
        return build_court_docket_groups(output_dir, dockets_file=output_dir / "court_dockets.parquet",
                                         native_file=native_file, edition=self.edition)


app = App(name="run-rollup-court-docket-groups", help=__doc__)


@app.default
def main(
    *,
    native_sha256: str,
    edition: str,
    output_dir: Path | None = None,
    skip_upload: bool = True,
    resume: bool = False,
    archive_root: Path | None = None,
) -> None:
    load_dotenv()
    CourtDocketGroupsRollup(
        native_sha256=native_sha256,
        edition=edition,
        output_dir=output_dir,
        skip_upload=skip_upload,
        resume=resume,
        archive_root=archive_root,
    ).run()


if __name__ == "__main__":
    app()
