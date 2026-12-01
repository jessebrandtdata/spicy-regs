"""Materialized dataset pipeline for the rulemaking join surface."""

from __future__ import annotations

from functools import cache
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, ClassVar

from cyclopts import App, Parameter
from loguru import logger

from spicy_regs.ontology.common import RunContext
from spicy_regs.ontology.federal_register import FederalRegisterIndex
from spicy_regs.pipelines.materialized import DatasetStage, MaterializedDatasetPipeline
from spicy_regs.transforms.build_agency_lifecycle_stats import build_agency_lifecycle_stats
from spicy_regs.transforms.build_comment_periods import build_comment_periods
from spicy_regs.transforms.build_lifecycles import build_lifecycles
from spicy_regs.transforms.build_proceedings import build_proceedings
from spicy_regs.transforms.build_regulatory_agenda import build_regulatory_agenda
from spicy_regs.transforms.build_rule_targets import build_rule_targets


#: Sources read as their pinned published tables, never through receipts: every field a stage reads is a public
#: column there, and their families stop publishing receipts (ss-vse3).
PUBLISHED_SOURCES = ("federal_register.parquet", "unified_agenda.parquet", "fr_docket_links.parquet")


def stage_text(dataset: str, path: Path) -> None:
    """Rewrite a published native table in place in the text shape the stages read.

    Each native list becomes the JSON text of its source column (``docket_ids`` as ``docket_ids_json``) and every
    other column its text; a file already in that shape is left alone. It is the published value, not the
    publisher's spelling: an agency entry keeps ``id``, ``name``, ``raw_name``, ``parent_id`` and ``slug``, and a CFR
    part reads as text whether the Register wrote ``60`` or ``"60"``, which the stages' parsers take alike.
    """
    import pyarrow.parquet as pq

    from spicy_regs.transforms.regulations_shape import NATIVE_FIELDS, published_as_source

    native = {target for source, (target, _) in NATIVE_FIELDS[dataset].items() if source != target}
    if not set(pq.read_schema(path).names) & native:
        return
    text = published_as_source(dataset, path, path.with_name(path.name + ".text"))
    text.replace(path)


class RulemakingDatasetPipeline(MaterializedDatasetPipeline):
    """Build one coherent generation of the rule-identity tables.

    A rule is a RIN on reginfo, a docket on regulations.gov, a set of CFR parts
    in the Code, and a document number in the Federal Register. Nothing joins
    the four. These stages do: ``rule_targets`` is the docket ↔ CFR ↔ RIN
    spine; ``proceedings`` promotes each rulemaking to a first-class record with
    its actions; ``regulatory_agenda`` links agenda items to those actions;
    ``comment_periods`` gives every notice stating a comment close its period, a named
    extension merged and a reopening apart;
    ``lifecycles`` pairs each docketed proceeding's proposal with its final from
    its cleaned events; and ``agency-lifecycle-stats`` estimates time to final.

    Stages run in dependency order and publish atomically as one generation
    under ``materialized/rulemaking/``, so a consumer never sees a spine from
    one run beside proceedings from another.
    """

    name: ClassVar[str] = "rulemaking-dataset"
    dataset_name: ClassVar[str] = "rulemaking"
    source_inputs: ClassVar[tuple[str, ...]] = (
        "dockets.parquet",
        "documents.parquet",
        "federal_register.parquet",
        "unified_agenda.parquet",
        "fr_docket_links.parquet",
    )
    prior_outputs: ClassVar[tuple[tuple[str, str], ...]] = (
        ("proceedings.parquet", "_proceedings_native_prior.parquet"),
    )
    published_outputs: ClassVar[tuple[str, ...]] = (
        "rule_targets.parquet",
        "proceedings.parquet",
        "regulatory_agenda_items.parquet",
        "agenda_item_proceedings.parquet",
        "comment_periods.parquet",
        "rulemaking_lifecycles.parquet",
        "lifecycle_events.parquet",
        "agency_lifecycle_stats.parquet",
    )

    def __init__(
        self,
        *,
        output_dir: Path | None = None,
        skip_upload: bool = True,
        allow_bootstrap: bool = False,
        run_id: str | None = None,
        asserted_at: str | None = None,
        allow_shrink: bool = False,
    ) -> None:
        super().__init__(
            output_dir=output_dir, skip_upload=skip_upload, allow_bootstrap=allow_bootstrap,
            run_id=run_id, asserted_at=asserted_at,
        )
        self.allow_shrink = allow_shrink

    def validate_before_publish(self, manifest_path: Path, *, allow_shrink: bool = False) -> None:
        """Refuse catastrophic row-count drops against the captured prior manifest unless overridden."""
        if allow_shrink or self.allow_shrink:
            logger.warning("allow_shrink=True: bypassing rulemaking row-count guard")
            return
        previous_path = manifest_path.parent / "_rulemaking_previous_manifest.json"
        if not previous_path.exists():
            return
        ratio_env = os.getenv("R2_MIN_SIZE_RATIO", "0.5")
        try:
            min_ratio = float(ratio_env)
        except ValueError as exc:
            raise RuntimeError(f"Invalid R2_MIN_SIZE_RATIO={ratio_env!r}; expected a float") from exc
        if not 0.0 <= min_ratio <= 1.0:
            raise RuntimeError(f"Invalid R2_MIN_SIZE_RATIO={min_ratio}; expected a value between 0 and 1")
        candidate = json.loads(manifest_path.read_text(encoding="utf-8"))
        previous = json.loads(previous_path.read_text(encoding="utf-8"))
        candidate_artifacts = candidate.get("artifacts") or {}
        previous_artifacts = previous.get("artifacts") or {}
        for name in self.published_outputs:
            prev_record = previous_artifacts.get(name)
            if not isinstance(prev_record, dict):
                continue
            prev_rows = prev_record.get("rows")
            if type(prev_rows) is not int or prev_rows <= 0:
                continue
            curr_record = candidate_artifacts.get(name)
            curr_rows = curr_record.get("rows") if isinstance(curr_record, dict) else None
            if type(curr_rows) is not int:
                raise RuntimeError(f"Rulemaking candidate manifest missing row count for {name}")
            ratio = curr_rows / prev_rows
            if curr_rows == 0 or ratio < min_ratio:
                raise RuntimeError(
                    f"Rulemaking shrink guard refused {name}: {curr_rows:,} rows vs prior {prev_rows:,} rows "
                    f"(ratio {ratio:.3f} < threshold {min_ratio}). Pass allow_shrink=True (or --allow-shrink) to override."
                )

    def _publish(self, *, manifest_path, pointer_path, artifact_paths) -> None:
        """Keep ordinary admission and uploads; guard the captured prior before they start."""
        from spicy_regs.sources import publication, r2

        next_pointer = json.loads(pointer_path.read_bytes(), object_pairs_hook=publication._pairs)
        next_manifest = json.loads(manifest_path.read_bytes(), object_pairs_hook=publication._pairs)
        next_snapshot = next_manifest["snapshot_id"]
        if (not publication.SNAPSHOT_ID.fullmatch(next_snapshot)
                or (next_pointer["dataset"], next_pointer["snapshot_id"], next_pointer["format_version"]) != (
                    "rulemaking", next_snapshot, next_manifest["format_version"])
                or next_manifest["dataset"] != "rulemaking"
                or next_manifest["format_version"] not in publication.SNAPSHOT_FORMAT_VERSIONS
                or next_pointer["manifest_key"] != f"materialized/rulemaking/snapshots/{next_snapshot}/manifest.json"):
            raise ValueError("Rulemaking candidate pointer and manifest differ")
        client = r2.get_r2_client()
        bucket = os.getenv("R2_BUCKET_NAME", "spicy-regs")
        directory = manifest_path.parent
        captured_pointer = directory / "_rulemaking_latest.json"
        captured_manifest = directory / "_rulemaking_previous_manifest.json"
        prior = captured_pointer.read_bytes() if captured_pointer.exists() else None
        stored = publication._get_bounded(client, bucket, publication.SNAPSHOT_POINTER)
        manifest_key = None
        manifest = None
        etag = None
        if prior is None:
            if not self.allow_bootstrap or stored is not None:
                raise ValueError("Rulemaking publication requires its captured full prior pointer")
        else:
            if stored is None or stored[0] != prior or not isinstance(stored[1], str) or not stored[1]:
                raise ValueError("Rulemaking prior pointer changed before publication")
            pointer = json.loads(prior, object_pairs_hook=publication._pairs)
            snapshot = pointer["snapshot_id"]
            manifest_key = f"materialized/rulemaking/snapshots/{snapshot}/manifest.json"
            if (not publication.SNAPSHOT_ID.fullmatch(snapshot) or pointer["dataset"] != "rulemaking"
                    or pointer["format_version"] not in publication.SNAPSHOT_FORMAT_VERSIONS
                    or pointer["manifest_key"] != manifest_key):
                raise ValueError("Rulemaking captured prior pointer is invalid")
            manifest = captured_manifest.read_bytes()
            old = json.loads(manifest, object_pairs_hook=publication._pairs)
            if (old["dataset"], old["snapshot_id"], old["format_version"]) != (
                    "rulemaking", snapshot, pointer["format_version"]):
                raise ValueError("Rulemaking captured prior manifest differs from its pointer")
            current_manifest = publication._get_bounded(client, bucket, manifest_key)
            if current_manifest is None or current_manifest[0] != manifest:
                raise ValueError("Rulemaking prior manifest changed before publication")
            self._require_receipt_archive(snapshot, manifest_key, old, manifest)
            etag = stored[1]
        self._rulemaking_pointer_guard = (client, bucket, etag, prior, manifest_key, manifest)
        try:
            super()._publish(manifest_path=manifest_path, pointer_path=pointer_path, artifact_paths=artifact_paths)
        finally:
            del self._rulemaking_pointer_guard

    def _require_receipt_archive(self, snapshot: str, manifest_key: str, prior: dict, raw: bytes) -> None:
        """Verify the exact manifest of any pinned or receipted live snapshot."""
        from spicy_regs.generation_retention import RECEIPT_ARCHIVE, receipt_archive_pins
        from spicy_regs.sources.publication import PublicationError, rulemaking_receipt

        if not RECEIPT_ARCHIVE.is_file():
            raise PublicationError(f"Cannot check the rulemaking receipt archive pins at {RECEIPT_ARCHIVE}")
        pins = receipt_archive_pins()
        pinned = any(pin.get("snapshotId") == snapshot for pin in pins.values())
        receipt_key = "etl_receipts.parquet"
        if not pinned and "etlReceipts" not in prior and receipt_key not in prior.get("artifacts", {}):
            return

        datasets = {Path(key).stem for key in self.published_outputs}
        prefix = manifest_key.removesuffix("/manifest.json")
        expected = {
            "family": self.dataset_name,
            "snapshotId": snapshot,
            "manifestSha256": "sha256:" + sha256(raw).hexdigest(),
            "publishedAt": prior.get("asserted_at"),
            "receipts": f"{prefix}/{receipt_key}",
        }
        if any(pins.get(name) != expected for name in datasets):
            raise PublicationError(
                f"Pin the live rulemaking receipt archive {snapshot} ({expected['manifestSha256']}) "
                "for all eight datasets before publication (scripts/pin_receipt_archive.py rulemaking)"
            )
        receipt = rulemaking_receipt({"snapshot_id": snapshot, "manifest_key": manifest_key, "manifest": prior})
        if receipt is None or set(receipt["datasets"]) != datasets:
            raise PublicationError("Live rulemaking receipt policies differ from the eight snapshot datasets")

    def _publish_pointer(self, pointer_path: Path) -> None:
        from spicy_regs.sources import publication
        from spicy_regs.sources.cloudflare import purge_urls

        client, bucket, etag, prior, manifest_key, manifest = self._rulemaking_pointer_guard
        stored = publication._get_bounded(client, bucket, publication.SNAPSHOT_POINTER)
        if (stored is None) != (prior is None) or stored is not None and (stored[0] != prior or stored[1] != etag):
            raise ValueError("Rulemaking prior pointer changed during publication")
        if manifest_key is not None:
            current_manifest = publication._get_bounded(client, bucket, manifest_key)
            if current_manifest is None or current_manifest[0] != manifest:
                raise ValueError("Rulemaking prior manifest changed during publication")
        if not publication._put_pointer(client, bucket, publication.SNAPSHOT_POINTER, pointer_path.read_bytes(), etag):
            raise ValueError("Rulemaking latest pointer changed at conditional publication")
        public_url = os.getenv("R2_PUBLIC_URL", "")
        if public_url:
            purge_urls([f"{public_url.rstrip('/')}/{publication.SNAPSHOT_POINTER}"])

    def _prime_sources(self, output_dir: Path) -> None:
        """Restore stage inputs from one captured index: native pairs through their receipts, and the Register and
        agenda tables (``PUBLISHED_SOURCES``) as their pinned published tables, read back as the stages read them."""
        from contextlib import nullcontext

        from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors
        from spicy_regs.selected_generations import unique_build_directory
        from spicy_regs.sources import publication, r2

        public_url = os.getenv("R2_PUBLIC_URL")
        with publication.snapshot(public_url) if public_url else nullcontext():
            self._selected_priors = SelectedPriors(unique_build_directory(output_dir), root=output_dir)
            for key in self.source_inputs:
                if key not in PUBLISHED_SOURCES:
                    if not self._selected_priors.download(key, output_dir / key):
                        raise ValueError(f"Rulemaking requires selected native input {key}")
                # A local run reads the table already beside it, as every materialized source does.
                elif not (not public_url and (output_dir / key).exists()) and not r2.download(key, output_dir / key):
                    raise ValueError(f"Rulemaking requires published input {key}")
        for dataset in ("federal_register", "unified_agenda"):
            stage_text(dataset, output_dir / f"{dataset}.parquet")

    def _prime_previous_generation(self, output_dir: Path) -> dict | None:
        """Restore the pinned proceedings table and clear scratch files from receipted builds."""
        manifest = super()._prime_previous_generation(output_dir)
        if manifest is None:
            (output_dir / "_proceedings_native_prior.parquet").unlink(missing_ok=True)
        elif not self.skip_upload:
            snapshot = manifest["snapshot_id"]
            manifest_key = f"materialized/rulemaking/snapshots/{snapshot}/manifest.json"
            raw = (output_dir / "_rulemaking_previous_manifest.json").read_bytes()
            self._require_receipt_archive(snapshot, manifest_key, manifest, raw)
        for name in ("_proceedings_prior.parquet", "_proceedings_receipts.parquet", "etl_receipts.parquet"):
            (output_dir / name).unlink(missing_ok=True)
        return manifest

    def _input_snapshot(self, output_dir: Path, previous_manifest: dict | None) -> dict:
        from spicy_regs.court_receipts import file_witness

        snapshot = super()._input_snapshot(output_dir, previous_manifest)
        snapshot["native_inputs"] = {
            name: {"generationId": generation, "subjects": [file_witness(p) for p in subjects],
                   # A retired input is its published table alone; its pin below names the generation read.
                   **({"receipts": file_witness(receipts)} if receipts is not None else {})}
            for name, (subjects, receipts, generation) in self._selected_priors.selections.items()
        }
        # A published source has no receipt pair to witness: its pin below names the generation read.
        snapshot["native_inputs"] |= {Path(key).stem: {} for key in PUBLISHED_SOURCES}
        index = self._selected_priors.selected.index
        if index is not None:
            from spicy_regs.sources.publication import table_pin
            for name, value in snapshot["native_inputs"].items():
                value["publication"] = table_pin(index, name + ".parquet")
        return snapshot

    def write_public_outputs(self, output_dir: Path) -> None:
        """Map the stage files to the existing public schemas after all stage readers finish."""
        from spicy_regs.transforms.regulations_shape import mapped_table

        with TemporaryDirectory(prefix="rulemaking-public-", dir=output_dir) as temp:
            staged = Path(temp)
            for key in self.published_outputs:
                mapped_table(Path(key).stem, output_dir / key, staged / key,
                             preserve_metadata=False, validate_identities=True)
            for key in self.published_outputs:
                (staged / key).replace(output_dir / key)

    def build_native(self, inputs, destination: Path, *, generation_id: str, prior=None):
        """Build the whole local rulemaking generation from qualified native inputs.

        Validate explicitly selected input receipts before running the stages.
        The local artifact binds the native public tables.
        """
        from rulespec_artifacts import publish_directory_no_replace

        from spicy_regs.generations import build_generation
        from spicy_regs.transforms.regulations_receipts import materialize_internal

        required = {Path(name).stem for name in self.source_inputs}
        if {selected.dataset for selected in inputs} != required or len(inputs) != len(required):
            raise ValueError("Native rulemaking requires exactly its declared source datasets")
        selected = list(inputs)
        if prior is not None:
            if prior.dataset != "proceedings":
                raise ValueError("Prior rulemaking identity must come from proceedings")
            selected.append(prior)
        context = RunContext.resolve(run_id=generation_id, prefix="rulemaking")

        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix="rulemaking-native-", dir=destination.parent) as temp:
            work = Path(temp)
            for source in selected:
                materialize_internal(source, work / f"{source.dataset}.parquet")
            if prior is not None:
                (work / "proceedings.parquet").rename(work / "_proceedings_native_prior.parquet")
            for stage in self.stages():
                stage.build(work, context)
            artifact = build_generation(
                work / "generation", family=self.dataset_name,
                files=[work / key for key in self.published_outputs],
                expected_keys=self.published_outputs, publication_status="local-partial",
            )
            publish_directory_no_replace(work / "generation", destination)
            return artifact

    def source_column_requirements(self) -> dict[str, tuple[str, ...]]:
        return {
            "dockets.parquet": (
                "docket_id",
                "rin",
                "docket_type",
                "title",
                "abstract",
                "agency_code",
                "modify_date",
            ),
            "documents.parquet": (
                "document_id",
                "docket_id",
                "additional_rins",
                "fr_doc_num",
                "document_type",
                "title",
                "agency_code",
                "posted_date",
                "modify_date",
                "comment_start_date",
                "comment_end_date",
                "withdrawn",
            ),
            "federal_register.parquet": (
                "document_number",
                "title",
                "abstract",
                "document_type",
                "publication_date",
                "comments_close_on",
                "docket_ids_json",
                "regulation_id_numbers_json",
                "cfr_references_json",
                "agencies_json",
                "volume",
                "start_page",
            ),
            "unified_agenda.parquet": (
                "rin",
                "agenda_edition",
                "legal_authority_json",
                "cfr_references_json",
                "title",
                "agency_code",
                "rule_stage",
                "priority_category",
                "major",
                "timetable_json",
                "first_action_date",
                "next_action_date",
            ),
            "fr_docket_links.parquet": (
                "document_number",
                "publication_date",
                "docket_id",
            ),
        }

    def stages(self) -> tuple[DatasetStage, ...]:
        # Every stage reads the one federal_register snapshot, so its index is built once
        # per generation rather than once per stage.
        @cache
        def fr_index(output_dir: Path) -> FederalRegisterIndex:
            return FederalRegisterIndex(output_dir / "federal_register.parquet")

        def rule_targets(output_dir: Path, context: RunContext) -> None:
            build_rule_targets(
                output_dir, run_id=context.run_id, asserted_at=context.asserted_at, fr_index=fr_index(output_dir)
            )

        def proceedings(output_dir: Path, context: RunContext) -> None:
            build_proceedings(
                output_dir, run_id=context.run_id, asserted_at=context.asserted_at, fr_index=fr_index(output_dir),
                allow_output_prior=False, prior_path=output_dir / "_proceedings_native_prior.parquet",
            )

        def regulatory_agenda(output_dir: Path, context: RunContext) -> None:
            build_regulatory_agenda(
                output_dir, run_id=context.run_id, asserted_at=context.asserted_at, fr_index=fr_index(output_dir)
            )

        def comment_periods(output_dir: Path, context: RunContext) -> None:
            build_comment_periods(
                output_dir, run_id=context.run_id, asserted_at=context.asserted_at, fr_index=fr_index(output_dir)
            )

        def lifecycles(output_dir: Path, context: RunContext) -> None:
            build_lifecycles(
                output_dir, run_id=context.run_id, asserted_at=context.asserted_at, fr_index=fr_index(output_dir)
            )

        def agency_lifecycle_stats(output_dir: Path, context: RunContext) -> None:
            build_agency_lifecycle_stats(output_dir, run_id=context.run_id, asserted_at=context.asserted_at)

        def native_outputs(output_dir: Path, _context: RunContext) -> None:
            self.write_public_outputs(output_dir)

        return (
            DatasetStage(
                name="rule-targets",
                depends_on=(),
                outputs=("rule_targets.parquet",),
                build=rule_targets,
            ),
            DatasetStage(
                name="proceedings",
                depends_on=("rule-targets",),
                outputs=("proceedings.parquet",),
                build=proceedings,
            ),
            DatasetStage(
                name="regulatory-agenda",
                depends_on=("proceedings",),
                outputs=("regulatory_agenda_items.parquet", "agenda_item_proceedings.parquet"),
                build=regulatory_agenda,
            ),
            DatasetStage(
                name="comment-periods",
                depends_on=("proceedings",),
                outputs=("comment_periods.parquet",),
                build=comment_periods,
            ),
            DatasetStage(
                name="lifecycles",
                depends_on=("proceedings", "regulatory-agenda"),
                outputs=("rulemaking_lifecycles.parquet", "lifecycle_events.parquet"),
                build=lifecycles,
            ),
            DatasetStage(
                name="agency-lifecycle-stats",
                depends_on=("lifecycles",),
                outputs=("agency_lifecycle_stats.parquet",),
                build=agency_lifecycle_stats,
            ),
            DatasetStage(
                name="native-outputs",
                depends_on=("agency-lifecycle-stats", "comment-periods"),
                outputs=(),  # Rewrites tables already attributed to their builder stages.
                build=native_outputs,
            ),
        )


app = App(
    name="materialize-rulemaking",
    help="Build and atomically publish the rulemaking join-surface dataset.",
)


@app.default
def main(
    *,
    output_dir: Annotated[Path | None, Parameter(help="Output directory")] = None,
    skip_upload: Annotated[bool, Parameter(help="Skip R2 upload (recommended while vetting)")] = True,
    allow_bootstrap: Annotated[
        bool,
        Parameter(help="Allow a first publication with no prior rulemaking generation"),
    ] = False,
    allow_shrink: Annotated[bool, Parameter(help="Allow rulemaking output row counts to shrink")] = False,
) -> None:
    RulemakingDatasetPipeline(
        output_dir=output_dir,
        skip_upload=skip_upload,
        allow_bootstrap=allow_bootstrap,
        allow_shrink=allow_shrink,
    ).run()


if __name__ == "__main__":
    app()
