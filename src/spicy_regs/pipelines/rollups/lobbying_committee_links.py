"""Rollup pipeline: lobbying_committee_links.parquet (lobbying organization → FEC committee it sponsors).

Derives the name bridge between the Senate LDA filings and the FEC committee tables: a lobbying client or registrant
whose name is the connected organization a committee states (see
:mod:`spicy_regs.transforms.build_lobbying_committee_links`). ``fec_committees.parquet`` and
``fec_committee_history.parquet`` are ingest rollups' outputs read as base inputs, as ``org-committee-links`` reads
them. ``lobbying_filings.parquet`` (three narrow columns of a 2M-row table) and ``fec_lobbyist_registrations.parquet``
are read from the public bucket with Parquet projection pushdown; a local copy in ``output_dir`` is preferred.
"""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.transforms.build_lobbying_committee_links import build_lobbying_committee_links


class LobbyingCommitteeLinksRollup(RollupPipeline):
    """Lobbying clients and registrants linked to the FEC committees that name them as sponsor."""

    name: ClassVar[str] = "lobbying-committee-links"
    inputs: ClassVar[tuple[str, ...]] = ("fec_committees.parquet", "fec_committee_history.parquet")
    remote_inputs: ClassVar[tuple[str, ...]] = ("lobbying_filings.parquet", "fec_lobbyist_registrations.parquet")
    output: ClassVar[str] = "lobbying_committee_links.parquet"

    def build(self, output_dir: Path) -> Path:
        return build_lobbying_committee_links(output_dir)


app = make_rollup_app(LobbyingCommitteeLinksRollup)

if __name__ == "__main__":
    app()
