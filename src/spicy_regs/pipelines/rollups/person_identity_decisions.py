"""Rollup pipeline: person_identity_decisions.parquet (frozen archival cross-source person log).

**FROZEN AT GENERATION ``f6ca49bb`` (``ss-kpea``, owner decision 2026-12-04; cutover 2026-12-06):**
``person-identity-decisions`` no longer appends new cross-source person identity decisions or
publishes new generations. ``spicyentities`` (``urn:spicyentities:catalog``) holds the ongoing
single cross-source person identity logbook; all 3,370 events from frozen generation
``sha256:f6ca49bb1163fb6f50a16a710e3f31ea8a7611dc5b9d95ab57f50809aa0a1cee`` (published
``2026-11-28T01:52:57Z``) were imported verbatim in ``seed-v24`` and cut over on ``2026-12-06``
at ``seed-v28`` (cutover lock ``b82f56d74c2a7d8d3a8dee9afa9192bc62499faaf35e8540774073bf68b11432``).

**RETIRED QUARANTINE PARTITION:** The unpublished 553-row ``quarantined`` partition path is
explicitly retired in ``spicy-regs`` (it was never published to R2; its sole retained artifact is
pinned in ``spicyentities`` Phase 2 acquisitions as ``wit-quarantine``,
``sha256:d70dbf4ad57179aa711fe32b1b04f70dd1e78af2f358c287c2341621c4d965e6``, and held exclusively
as ``linked/review-queue`` rows in ``urn:spicyentities:catalog`` since the 2026-12-06 cutover).

Read-only verification helpers (:data:`SCHEMA`, :func:`read_decisions_jsonl`,
:func:`verify_decisions_parquet`) remain intact so existing MCP/SQL/DDK readers and historical
joins against the frozen ``f6ca49bb`` snapshot continue working cleanly.

Implemented as a :class:`RollupPipeline` subclass — **not** a ``LOCAL_FAMILIES`` entry — so
local verification never hits ``local_publication.py``'s 40 GiB dry-run disk floor.
"""
from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar

import pyarrow as pa
import pyarrow.parquet as pq
from cyclopts import App, Parameter
from dotenv import load_dotenv

from spicy_regs import identity_review
from spicy_regs.identity_review import (
    PERSON_RULE,
    FrozenLogbookError,
    _canonical,
    verify_person_history,
)
from spicy_regs.parquet_layout import write_table
from spicy_regs.pipelines.rollups.base import RollupPipeline, file_scope_digest

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence

FAMILY = "person-identity-decisions"
TABLE = "person_identity_decisions"
OUTPUT = f"{TABLE}.parquet"
POLICY_VERSION = PERSON_RULE
IDENTITY_FIELDS = ("event_id",)
OWNER_APPROVAL_ENV = "PERSON_IDENTITY_OWNER_APPROVAL"
DECISIONS_LOG_ENV = "PERSON_IDENTITY_DECISIONS_LOG"

FROZEN_GENERATION_DIGEST = identity_review.PERSON_LOGBOOK_FROZEN_GENERATION
FROZEN_GENERATION_SHORT = identity_review.PERSON_LOGBOOK_FROZEN_GENERATION_SHORT
FROZEN_ROW_COUNT = identity_review.PERSON_LOGBOOK_FROZEN_ROW_COUNT
FROZEN_PUBLISHED_AT = identity_review.PERSON_LOGBOOK_FROZEN_PUBLISHED_AT
SUPERSEDED_BY_CATALOG = identity_review.PERSON_LOGBOOK_SUPERSEDED_BY_CATALOG
CUTOVER_IMPORT_RELEASE = identity_review.PERSON_LOGBOOK_CUTOVER_IMPORT_RELEASE
CUTOVER_RELEASE = identity_review.PERSON_LOGBOOK_CUTOVER_RELEASE
CUTOVER_DATE = identity_review.PERSON_LOGBOOK_CUTOVER_DATE
CUTOVER_LOCK_SHA256 = identity_review.PERSON_LOGBOOK_CUTOVER_LOCK_SHA256
RETIRED_QUARANTINE_ARTIFACT = identity_review.PERSON_LOGBOOK_RETIRED_QUARANTINE_ARTIFACT
RETIRED_QUARANTINE_SHA256 = identity_review.PERSON_LOGBOOK_RETIRED_QUARANTINE_SHA256
RETIRED_QUARANTINE_ROW_COUNT = identity_review.PERSON_LOGBOOK_RETIRED_QUARANTINE_ROW_COUNT
FROZEN_LOGBOOK_MESSAGE = identity_review.PERSON_LOGBOOK_FROZEN_MESSAGE

#: Explicit Arrow schema for ``person_identity_decisions.parquet`` (receipts retired; evidence in columns).
SCHEMA = pa.schema([
    pa.field("event_ordinal", pa.int64(), nullable=False),
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("previous_event_id", pa.string(), nullable=True),
    pa.field("policy_version", pa.string(), nullable=False),
    pa.field("rule", pa.string(), nullable=False),
    pa.field("decision", pa.string(), nullable=False),
    pa.field("candidate_id", pa.string(), nullable=False),
    pa.field("candidate_digest", pa.string(), nullable=False),
    pa.field("witness_key", pa.string(), nullable=False),
    pa.field("external_native_id", pa.string(), nullable=False),
    pa.field("relation", pa.string(), nullable=False),
    pa.field("role", pa.string(), nullable=False),
    pa.field("stated_name", pa.string(), nullable=False),
    pa.field("stated_org", pa.string(), nullable=False),
    pa.field("body_sha256", pa.string(), nullable=False),
    pa.field("page_or_offset", pa.string(), nullable=False),
    pa.field("quoted_span", pa.string(), nullable=False),
    pa.field("release_id", pa.string(), nullable=True),
    pa.field("source_generation_digest", pa.string(), nullable=True),
    pa.field("reviewer", pa.string(), nullable=False),
    pa.field("decided_at", pa.string(), nullable=False),
    pa.field("reason", pa.string(), nullable=False),
    pa.field("valid_from", pa.string(), nullable=True),
    pa.field("valid_to", pa.string(), nullable=True),
    pa.field("validity_basis", pa.string(), nullable=False),
    pa.field("evidence_json", pa.string(), nullable=False),
    pa.field("scope_json", pa.string(), nullable=False),
    pa.field("event_json", pa.string(), nullable=False),
])


def read_decisions_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read a bounded JSONL person-identity decision log and refuse incomplete final lines."""
    if not path.exists():
        raise FileNotFoundError(f"Person identity decisions log not found: {path}")
    raw = path.read_bytes()
    if len(raw) > 50 * 1024 * 1024:
        raise ValueError("Person identity decisions log exceeds 50 MiB bound")
    text = raw.decode("utf-8")
    if text and not text.endswith("\n"):
        raise ValueError("Person identity decisions log has an incomplete final line")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def event_to_row(event: Mapping[str, Any], *, ordinal: int) -> dict[str, Any]:
    """Flatten one verified ``person-identity-review/1`` event into a typed Parquet row."""
    candidate = event["candidate"]
    scope = event["scope"]
    return {
        "event_ordinal": ordinal,
        "event_id": event["event_id"],
        "previous_event_id": event["previous_event_id"],
        "policy_version": event["policy_version"],
        "rule": event["rule"],
        "decision": event["decision"],
        "candidate_id": candidate["candidate_id"],
        "candidate_digest": event["candidate_digest"],
        "witness_key": event["witness_key"],
        "external_native_id": event["external_native_id"],
        "relation": scope["relationship"],
        "role": scope["role"],
        "stated_name": candidate["stated_name"],
        "stated_org": candidate["stated_org"],
        "body_sha256": candidate["body_sha256"],
        "page_or_offset": candidate["page_or_offset"],
        "quoted_span": candidate["quoted_span"],
        "release_id": candidate.get("release_id"),
        "source_generation_digest": candidate.get("source_generation_digest"),
        "reviewer": event["reviewer"],
        "decided_at": event["decided_at"],
        "reason": event["reason"],
        "valid_from": scope.get("valid_from"),
        "valid_to": scope.get("valid_to"),
        "validity_basis": scope["validity_basis"],
        "evidence_json": _canonical(event["evidence"]).decode("utf-8"),
        "scope_json": _canonical(scope).decode("utf-8"),
        "event_json": _canonical(dict(event)).decode("utf-8"),
    }


def build_person_identity_decisions(
    output_dir: Path,
    *,
    history: Sequence[Mapping[str, Any]] | None = None,
    history_path: Path | None = None,
    evidence: CaptureEvidence | None = None,
    allow_frozen_local_replay: bool = False,
) -> Path:
    """Verify the complete hash-chained person decision log and materialize ``person_identity_decisions.parquet``.

    Refuses by default with :class:`FrozenLogbookError` because ``person-identity-decisions`` is
    frozen at generation ``f6ca49bb`` (``ss-kpea``) and ``spicyentities``
    (``urn:spicyentities:catalog``) holds the single cross-source person identity logbook. Pass
    ``allow_frozen_local_replay=True`` only for offline historical verification/replay tests.
    """
    if not allow_frozen_local_replay:
        raise FrozenLogbookError(FROZEN_LOGBOOK_MESSAGE)
    if history is not None and history_path is not None:
        raise ValueError("Specify either history or history_path, not both")
    resolved_path: Path | None = None
    if history is None:
        if history_path is None:
            env_path = os.environ.get(DECISIONS_LOG_ENV)
            if not env_path:
                raise ValueError(
                    f"A person identity decisions log is required (pass history_path or set {DECISIONS_LOG_ENV})"
                )
            resolved_path = Path(env_path)
        else:
            resolved_path = history_path
        events = read_decisions_jsonl(resolved_path)
    else:
        events = [dict(e) for e in history]

    verified = verify_person_history(events)
    if evidence is not None:
        if resolved_path is not None:
            evidence.retain_file(
                resolved_path,
                stage="person-identity-decisions-log",
                raw_source=False,
                policy_version=POLICY_VERSION,
                event_count=len(verified),
            )
        else:
            canonical_log = b"".join(_canonical(event) + b"\n" for event in verified)
            evidence.retain_bytes(
                canonical_log,
                stage="person-identity-decisions-log",
                raw_source=False,
                policy_version=POLICY_VERSION,
                event_count=len(verified),
            )

    rows = [event_to_row(event, ordinal=idx) for idx, event in enumerate(verified)]

    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / OUTPUT
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    write_table(table, out_path, compression="zstd")
    return out_path


def verify_decisions_parquet(path: Path) -> list[dict[str, Any]]:
    """Read back ``person_identity_decisions.parquet`` and verify full hash-chain continuity."""
    table = pq.read_table(path)
    if table.schema != SCHEMA:
        raise ValueError("person_identity_decisions.parquet schema differs from declared SCHEMA")
    rows = sorted(table.to_pylist(), key=lambda r: r["event_ordinal"])
    events: list[dict[str, Any]] = []
    for expected_ord, row in enumerate(rows):
        if row["event_ordinal"] != expected_ord:
            raise ValueError(f"Non-contiguous event_ordinal {row['event_ordinal']} (expected {expected_ord})")
        event = json.loads(row["event_json"])
        if event["event_id"] != row["event_id"] or event["previous_event_id"] != row["previous_event_id"]:
            raise ValueError("Column event_id/previous_event_id disagrees with canonical event_json")
        if event["witness_key"] != row["witness_key"] or event["candidate_digest"] != row["candidate_digest"]:
            raise ValueError("Column witness_key/candidate_digest disagrees with canonical event_json")
        events.append(event)
    return verify_person_history(events)


class PersonIdentityDecisionsRollup(RollupPipeline):
    """Frozen archival rollup for cross-source person identity decisions (superseded by spicyentities)."""

    name: ClassVar[str] = FAMILY
    retain_source_evidence: ClassVar[bool] = True
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = OUTPUT

    def __init__(
        self,
        *,
        output_dir: Path | None = None,
        skip_upload: bool = True,
        resume: bool = False,
        require_resume_candidate: bool = False,
        history_path: Path | None = None,
        history: Sequence[Mapping[str, Any]] | None = None,
        owner_approval_ref: str | None = None,
        allow_frozen_local_replay: bool = False,
    ) -> None:
        super().__init__(
            output_dir=output_dir,
            skip_upload=skip_upload,
            resume=resume,
            require_resume_candidate=require_resume_candidate,
        )
        self.history_path = history_path
        self.history = history
        self.owner_approval_ref = owner_approval_ref or os.environ.get(OWNER_APPROVAL_ENV)
        self.allow_frozen_local_replay = allow_frozen_local_replay

    def invocation_scope(self) -> dict[str, Any]:
        scope = super().invocation_scope()
        if self.history is not None:
            canonical_log = b"".join(_canonical(dict(event)) + b"\n" for event in self.history)
            history_digest: str | None = "sha256:" + hashlib.sha256(canonical_log).hexdigest()
        else:
            env_path = os.environ.get(DECISIONS_LOG_ENV)
            resolved = self.history_path or (Path(env_path) if env_path else None)
            history_digest = file_scope_digest(resolved)
        scope["person_identity_decisions"] = {
            "history_sha256": history_digest,
            "owner_approval_ref": (self.owner_approval_ref or "").strip() or None,
        }
        return scope

    def _validate_resumed_candidate(self, gen_dir: Path, artifact) -> None:
        if not self.skip_upload:
            raise FrozenLogbookError(FROZEN_LOGBOOK_MESSAGE)

    def run(self, *, read_operation=None) -> None:
        """Refuse live publication unconditionally and refuse local builds unless explicitly replaying."""
        if not self.skip_upload or not self.allow_frozen_local_replay:
            raise FrozenLogbookError(FROZEN_LOGBOOK_MESSAGE)
        super().run(read_operation=read_operation)

    def build(self, output_dir: Path) -> Path:
        if not self.skip_upload or not self.allow_frozen_local_replay:
            raise FrozenLogbookError(FROZEN_LOGBOOK_MESSAGE)
        out_path = build_person_identity_decisions(
            output_dir,
            history=self.history,
            history_path=self.history_path,
            evidence=self.source_evidence,
            allow_frozen_local_replay=self.allow_frozen_local_replay,
        )
        verify_decisions_parquet(out_path)
        return out_path


app = App(
    name=f"run-rollup-{PersonIdentityDecisionsRollup.name}",
    help=(
        "Frozen archival rollup (ss-kpea, generation f6ca49bb): refuses new appends and publications; "
        "read the pinned spicyentities catalog (urn:spicyentities:catalog) instead."
    ),
)


@app.default
def main(
    *,
    output_dir: Annotated[Path | None, Parameter(help="Output directory")] = None,
    history_path: Annotated[Path | None, Parameter(help="JSONL decision log path")] = None,
    owner_approval_ref: Annotated[str | None, Parameter(help="Historical owner rule-approval reference")] = None,
    skip_upload: Annotated[bool, Parameter(help="Skip R2 upload (family is permanently frozen at f6ca49bb)")] = True,
    resume: Annotated[
        bool, Parameter(help="Resume a verified retained generation candidate before rebuilding")
    ] = False,
) -> None:
    load_dotenv()
    PersonIdentityDecisionsRollup(
        output_dir=output_dir,
        skip_upload=skip_upload,
        resume=resume,
        history_path=history_path,
        owner_approval_ref=owner_approval_ref,
    ).run()


if __name__ == "__main__":
    app()
