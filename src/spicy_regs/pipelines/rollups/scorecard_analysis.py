"""Publish exact scorecard identity links from immutable congressional inputs."""

from __future__ import annotations

from collections.abc import Mapping
from os import getenv
from pathlib import Path
from typing import ClassVar

from spicy_regs.scorecards.inputs import stage_member
from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import publication
from spicy_regs.transforms.build_scorecard_analysis import (
    INPUTS, OUTPUTS, analysis_input_entries, build_scorecard_analysis,
)


class ScorecardAnalysisRollup(RollupPipeline):
    """One analysis family, pinned independently from source scorecard refreshes."""

    name: ClassVar[str] = "scorecard-analysis"
    inputs: ClassVar[tuple[str, ...]] = INPUTS
    outputs: ClassVar[tuple[str, ...]] = OUTPUTS

    def _prime(self, output_dir: Path, snapshot: Mapping | None = None) -> dict[str, dict]:
        """Verify every member, including partitioned bill tables, under one index."""
        self.__dict__.pop("_scorecard_input_pins", None)
        self.__dict__.pop("_scorecard_input_paths", None)
        if snapshot is None:
            raise publication.PublicationError("Scorecard analysis requires a captured publication index")
        publication.require_live_receipt_pins(
            dict(snapshot), [key.removesuffix(".parquet") for key in self.outputs]
        )
        entries = analysis_input_entries(snapshot)
        if any("etlReceipts" in owner for owner in entries.values()):
            raise publication.PublicationError("Scorecard analysis requires receipt-retired published inputs")
        self._scorecard_projected_official_index = snapshot
        public_url = getenv("R2_PUBLIC_URL")
        manifest_cache: dict[tuple[str, str], bytes] = {}
        parents, paths = {}, {}
        for key in self.inputs:
            owner = publication.table_owner(snapshot, key)
            if owner is None:
                raise publication.PublicationError(f"Scorecard analysis requires managed input {key}")
            parents[key] = publication.table_pin(snapshot, key)
            members = publication.table_members(
                snapshot, key, base_url=public_url, manifest_cache=manifest_cache
            )
            paths[key.removesuffix(".parquet")] = []
            for member in members:
                target = output_dir / member.key
                def fetch(selected, destination):
                    if not public_url:
                        raise publication.PublicationError("Missing analysis input and R2_PUBLIC_URL")
                    return publication.fetch_member(public_url, selected, destination, key)

                try:
                    stage_member(member, target, fetch=fetch)
                except ValueError:
                    raise publication.PublicationError(f"Analysis input differs from its pin: {member.key}") from None
                paths[key.removesuffix(".parquet")].append(target)
        self._scorecard_public_url = public_url
        self._scorecard_manifest_cache = manifest_cache
        self._scorecard_input_pins = {key.removesuffix(".parquet"): value for key, value in parents.items()}
        self._scorecard_input_paths = paths
        return parents

    def build(self, output_dir: Path) -> tuple[Path, ...]:
        if not hasattr(self, "_scorecard_input_pins"):
            raise publication.PublicationError("Prime verified scorecard analysis inputs before building")
        return build_scorecard_analysis(
            output_dir,
            input_pins=self._scorecard_input_pins,
            input_paths=self._scorecard_input_paths,
            comparison_index=self._scorecard_projected_official_index,
            official_receipts={},
            projected_official_index=self._scorecard_projected_official_index,
            manifest_base_url=getattr(self, "_scorecard_public_url", None),
            manifest_cache=getattr(self, "_scorecard_manifest_cache", None),
        )


app = make_rollup_app(ScorecardAnalysisRollup)

if __name__ == "__main__":
    app()
