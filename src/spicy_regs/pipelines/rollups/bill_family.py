"""Rollup pipeline: the bill-family tables (``FAMILY_TABLES`` and activity events) from one acquisition pass.

Like the other ingesting rollups it reads no base table from R2, so ``inputs``
is empty and the incremental merge with each prior published table happens
inside the transform. ``bill_sections`` is published one file per Congress
(``partitioned``, from the transform's ``PARTITIONED``), so a nightly rewrites
the sitting Congress's file and publication copies the rest. It declares ``outputs`` rather than ``output`` because one
expensive pass — the BILLSTATUS archives, the GovInfo printings and the model
calls — fills them all; one rollup per table would repeat that pass once per
table. The published ``bill_vote_references`` table gives the votes rollup the
roll calls named by bill actions. Internal generation checkpoint sidecars under
``processing_checkpoints/`` hold builder-only state for the BILLSTATUS archive
listing and pre-BILLSTATUS backfill.
The builder uses those checkpoints to skip unchanged archives, resume detail
reads, and remember which Congress/type lists it finished walking. Scope comes from the workflow
inputs ``BILL_FAMILY_CONGRESSES`` and ``BILL_FAMILY_BILL_TYPES``, defaulting to
the current Congress and all eight bill types.
Printing bodies come from the keyless BILLS bulk folders from the 113th Congress
on (``transforms/bill_family_bodies.py``), each zip read once for the printings
it holds; ``BILL_FAMILY_MAX_VERSION_FETCHES`` bounds the per-package route that
remains for older printings and what bulk does not hold, and the pre-108
metadata-backfill request budget; it defaults to 600, and zero disables those
requests without disabling BILLSTATUS or bulk text reads (model-call policy is
separate from this acquisition cap). The ``congress_bills`` merge
reads the published ``laws`` table best-effort to fill
``statutes_at_large_cite`` (``transforms/table_merge.py``) — a ``soft_input``,
absent or stale without failing anything — which is why the ``laws`` rollup's
cron fires before this one's.
"""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import ClassVar

from spicy_regs.bill_source_pointers import DESCRIPTIONS as SOURCE_POINTER_DESCRIPTIONS
from spicy_regs.pipelines.rollups.base import file_scope_digest, make_rollup_app
from spicy_regs.pipelines.rollups.subject_receipts import LegislativeTableRollup as RollupPipeline
from spicy_regs.transforms.build_bill_family import (
    ARCHIVES_TABLE,
    BACKFILLS_TABLE,
    BACKFILL_WALKS_TABLE,
    FAMILY_TABLES,
    MAX_VERSION_FETCHES,
    PARTITIONED,
    VOTE_REFERENCES_TABLE,
    build_bill_family,
)


class BillFamilyRollup(RollupPipeline):
    """Bills, actions, committees, printings, sections, diffs and model tables (BILLSTATUS + GovInfo)."""

    name: ClassVar[str] = "bill-family"
    congress_outputs: ClassVar[bool] = True
    source_pointer_datasets: ClassVar[frozenset[str]] = frozenset(SOURCE_POINTER_DESCRIPTIONS)
    inputs: ClassVar[tuple[str, ...]] = ()
    soft_inputs: ClassVar[tuple[str, ...]] = ("laws.parquet",)
    outputs: ClassVar[tuple[str, ...]] = tuple(f"{contract}.parquet" for contract, _ in FAMILY_TABLES) + (
        "public_activity_events.parquet",
        f"{ARCHIVES_TABLE}.parquet",
        f"{VOTE_REFERENCES_TABLE}.parquet",
        f"{BACKFILLS_TABLE}.parquet",
        f"{BACKFILL_WALKS_TABLE}.parquet",
    )

    retain_source_evidence: ClassVar[bool] = True
    #: The explicit migration onto a prior without these tables: ``bill_cosponsors`` (the 18-table generation
    #: ``72899ab3``, should the pointer be rolled back to it) and spicy-docs 0.54.0's ``bill_committee_activities``
    #: and ``cbo_feed_items``. Inert once a table is published, since publication checks a union; remove each after
    #: its first publish.
    added_tables: ClassVar[tuple[str, ...]] = (
        "bill_cosponsors.parquet", "bill_committee_activities.parquet", "cbo_feed_items.parquet",
        "cbo_estimate_cards.parquet")
    partitioned: ClassVar[Mapping[str, tuple[str, ...]]] = {
        f"{name}.parquet": (partitioning.column,) for name, partitioning in PARTITIONED.items()
    }

    def invocation_scope(self) -> dict:
        scope = super().invocation_scope()
        manifest_raw = os.environ.get("BILL_FAMILY_CBO_ARCHIVE_MANIFEST", "").strip()
        if manifest_raw:
            scope["bill_family"] = {"cbo_archive_manifest_sha256": file_scope_digest(Path(manifest_raw))}
        return scope

    def build(self, output_dir: Path) -> tuple[Path, ...]:
        raw = os.environ.get("BILL_FAMILY_MAX_VERSION_FETCHES", "").strip()
        if raw and (not raw.isascii() or not raw.isdecimal()):
            raise ValueError("BILL_FAMILY_MAX_VERSION_FETCHES must be a nonnegative integer; zero disables acquisition")
        budget = int(raw) if raw else MAX_VERSION_FETCHES
        ids = tuple(os.environ.get("BILL_FAMILY_CHILD_BILL_IDS", "").split())
        directory = os.environ.get("BILL_FAMILY_CHILD_CHECKPOINT_DIR")
        child_scope = {"child_bill_ids": ids, "child_checkpoint_dir": Path(directory) if directory else None}
        return self.build_tables(
            output_dir, build_bill_family, max_version_fetches=budget, evidence=self.source_evidence,
            **(child_scope if ids or directory else {}),
        )


app = make_rollup_app(BillFamilyRollup)

if __name__ == "__main__":
    app()
