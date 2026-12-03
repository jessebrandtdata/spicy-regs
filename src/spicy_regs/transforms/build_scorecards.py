"""Replace complete publisher editions; preserve every failed or unobserved scope."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import shutil
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pyarrow.parquet as pq
from spicy_docs.transport.credentials import CredentialRefusedError

from spicy_regs.scorecards.errors import NoScorecardsDue, ScorecardRefreshError
from spicy_regs.scorecards.registry import REGISTRY, check_live_edition, load_registry, select_sources
from spicy_regs.scorecards.acquisition import MAX_BYTES, MAX_REQUESTS, ScorecardTransportError, bounded_fetch, validate_limits
from spicy_regs.source_evidence import CaptureEvidence, SourceEvidenceError
from spicy_regs.sources import r2
from spicy_regs.scorecards.etl import (
    POLICIES,
    SOURCE_NAMES,
    admitted_read_policies,
    merge_family_slices,
    read_family,
    verify_family_readback,
    write_family,
)

TABLE_NAMES = SOURCE_NAMES
OUTPUTS = tuple(name + ".parquet" for name in TABLE_NAMES)


def installed_provider():
    """Import only the installed package; never reach into a sibling checkout."""
    from spicy_docs.schemas.scorecard_tables import SCORECARD_TABLES
    from spicy_docs.sources.scorecards import get_adapter
    from spicy_docs.sources.scorecards.common import ScorecardContext, ScorecardSourceError, validate_scorecard_bundle

    return SimpleNamespace(
        contracts=SCORECARD_TABLES,
        get_adapter=get_adapter,
        context=ScorecardContext,
        validate=validate_scorecard_bundle,
        refusal=ScorecardSourceError,
    )


def _fatal(error: BaseException) -> None:
    """An owner may wrap transport errors; integrity and credentials still abort."""
    seen = set()
    current = error
    while current is not None and id(current) not in seen:
        if isinstance(current, (SourceEvidenceError, CredentialRefusedError, ScorecardTransportError)):
            raise current
        seen.add(id(current))
        current = current.__cause__ or current.__context__



@dataclass(frozen=True)
class PriorNativeBundle:
    """Verified local staging of a current-policy plain native prior scorecard generation."""

    directory: Path


def _stage_prior(
    output_dir,
    evidence,
    contracts,
    download_prior,
    *,
    materialize: bool = True,
):
    """Verify legacy or plain native prior tables."""
    snapshot = evidence.read_snapshot or {"families": {}}
    prior = snapshot["families"].get("scorecards")
    if prior is None:
        return ({name: [] for name in contracts}, {name: False for name in contracts}, False) if materialize else None
    if "etlReceipts" in prior:
        raise ScorecardRefreshError("Prior scorecard family still declares retired etlReceipts")
    is_native = any("columns" in pin for pin in prior["tables"].values())
    if is_native:
        selected = admitted_read_policies(
            TABLE_NAMES,
            columns={Path(key).stem: value["columns"] for key, value in prior["tables"].items()},
        )
        expected = {name + ".parquet" for name, policy in selected.items() if not policy.receipt_only}
    else:
        selected = None
        expected = set(OUTPUTS)
    if set(prior["tables"]) != expected:
        raise ScorecardRefreshError("Prior scorecard family does not contain the complete frozen table set")
    directory = output_dir / (".scorecard-prior-" + uuid4().hex)
    directory.mkdir()
    try:
        result = {}
        for key in sorted(expected):
            path = directory / key
            if not download_prior(key, path):
                raise ScorecardRefreshError("A managed prior scorecard table is unavailable")
            pin = prior["tables"][key]
            with path.open("rb") as stream:
                digest = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
            if pin.get("sha256") != digest or pin.get("byteSize") != path.stat().st_size:
                raise ScorecardRefreshError("Managed prior scorecard table differs from its immutable pin")
            if is_native:
                assert selected is not None
                name = path.stem
                with pq.ParquetFile(path) as parquet:
                    if not parquet.schema_arrow.equals(selected[name].subject_schema):
                        raise ScorecardRefreshError(f"Prior scorecard table {name} schema differs from admitted policy")
                    if "rows" in pin and parquet.metadata.num_rows != pin["rows"]:
                        raise ScorecardRefreshError(f"Prior scorecard table {name} row count differs from pin")
            else:
                result[path.stem] = pq.ParquetFile(path).read().to_pylist()
        if is_native:
            assert selected is not None
            outdated = [name for name in TABLE_NAMES if selected[name] != POLICIES[name]]
            if outdated:
                raise ScorecardRefreshError(
                    "Prior receiptless scorecard tables differ from current policy: " + ", ".join(outdated)
                )
            if not materialize:
                return PriorNativeBundle(directory=directory)
            rows = read_family(directory, TABLE_NAMES, include_omitted=True)
            shutil.rmtree(directory, ignore_errors=True)
            return rows, {name: True for name in contracts}, True
        shutil.rmtree(directory, ignore_errors=True)
        return result, {name: True for name in contracts}, False
    except BaseException:
        shutil.rmtree(directory, ignore_errors=True)
        raise


def _prior_tables(output_dir, evidence, contracts, download_prior):
    """Verify and materialize prior scorecard tables."""
    return _stage_prior(
        output_dir,
        evidence,
        contracts,
        download_prior,
        materialize=True,
    )


def _accept(result, edition, source, receipts, provider, parser_version):
    provider.validate(result.tables)
    if set(result.tables) != set(TABLE_NAMES):
        raise ScorecardRefreshError("Provider changed the frozen scorecard table set")
    if result.scorecard_id != edition.scorecard_id or not result.completeness_rule:
        raise provider.refusal("Acquisition identity or completeness witness differs from selected edition")
    rows = result.tables
    if len(rows["scorecards"]) != 1 or len(rows["scorecard_snapshots"]) != 1:
        raise provider.refusal("Acquisition must contain exactly one whole edition")
    card, snapshot = rows["scorecards"][0], rows["scorecard_snapshots"][0]
    if (
        card["scorecard_id"] != result.scorecard_id
        or card["publisher_id"] != source.publisher_id
        or snapshot["snapshot_id"] != result.snapshot_id
        or snapshot["evidence_policy"] != source.evidence_policy
        or snapshot["completeness_rule"] != result.completeness_rule
        or snapshot["parser_version"] != parser_version
        or (edition.chamber is not None and card["chamber_scope_text"] != edition.chamber)
        or any(
            row.get("scorecard_id") != result.scorecard_id
            for name, group in rows.items()
            if name != "scorecard_publishers"
            for row in group
        )
        or any(row["publisher_id"] != source.publisher_id for row in rows["scorecard_publishers"])
    ):
        raise provider.refusal("Acquisition escaped its selected publisher or edition scope")
    if source.evidence_policy == "metadata_only":
        try:
            suffix = result.snapshot_id.removeprefix("scorecard-snapshot:")
            opaque = UUID(suffix)
            if result.snapshot_id != "scorecard-snapshot:" + str(opaque) or opaque.version != 4:
                raise ValueError("Not an opaque observation ID")
        except (ValueError, AttributeError) as error:
            raise SourceEvidenceError("Metadata-only snapshot must use an opaque UUID4 observation identity") from error
    selected = json.loads(snapshot["capture_ids_json"])
    if (
        set(result.capture_ids) != set(selected)
        or len(result.capture_ids) != len(set(result.capture_ids))
        or not set(selected) <= receipts.keys()
    ):
        raise SourceEvidenceError("Edition capture selection differs from observed evidence")
    for capture_id in selected:
        receipt = receipts[capture_id]
        if (
            receipt["status_code"] != 200
            or receipt["response_complete"] is not True
            or receipt["byte_size"] <= 0
            or receipt["evidence_policy"] != source.evidence_policy
        ):
            raise provider.refusal("Selected edition capture is not a complete successful source body")
    for group in rows.values():
        for row in group:
            receipt = receipts.get(row["capture_id"])
            if receipt is None or row["source_url"] != receipt["resolved_url"]:
                raise SourceEvidenceError("Source row locator differs from observed capture metadata")
    if not rows["scorecard_members"]:
        raise provider.refusal("An empty member result cannot establish a complete scorecard")
    declared = json.loads(snapshot["source_declared_counts_json"] or "{}")
    parsed = json.loads(snapshot["parsed_counts_json"] or "{}")
    if not isinstance(declared, dict) or not isinstance(parsed, dict):
        raise provider.refusal("Invalid source count witness")
    for name in TABLE_NAMES:
        if name in parsed and (type(parsed[name]) is not int or parsed[name] != len(rows[name])):
            raise provider.refusal("Parser row count witness differs from source rows")
        if name in declared and declared[name] != len(rows[name]):
            raise provider.refusal("Source-declared table count differs from parsed rows")


def build_scorecards(
    output_dir: Path,
    *,
    evidence: CaptureEvidence,
    registry: Path = REGISTRY,
    publishers=(),
    editions=(),
    historical_backfill=False,
    force=False,
    provider=None,
    pdf_extractor=None,
    retain_extraction=None,
    fetch_factory: Callable = bounded_fetch,
    download_prior: Callable = r2.download,
    now: datetime | None = None,
    max_bytes: int = MAX_BYTES,
    max_requests: int = MAX_REQUESTS,
    validate_acquisitions: Callable | None = None,
    validate_readback: Callable | None = None,
) -> tuple[Path, ...]:
    """Acquire explicit selected scopes and construct one complete source family.

    A PDF host injects the existing SpicyDocs extractor and private observation
    retention together. These objects never enter public evidence or table rows.
    The host owns the model choice and private storage outside publication trees.
    A synchronous readback validator may inspect the pin-verified prior and
    persisted current rows before success; rows are not reused across a later
    filesystem or generation admission boundary.
    """
    validate_limits(max_bytes, max_requests)
    if (pdf_extractor is None) != (retain_extraction is None):
        raise ScorecardRefreshError("PDF extraction requires both an extractor and private observation retention")
    now = now or datetime.now(UTC)
    sources = select_sources(load_registry(registry), publishers=publishers, historical_backfill=historical_backfill)
    due = []
    for source in sources:
        prior = evidence.inherited_event("scorecard-source-attempt", publisher_id=source.publisher_id)
        if source.due(now, prior.get("observed_at") if prior else None, force=force):
            due.append(source)
    if not due:
        evidence.event("scorecard-no-op", reason_code="no_sources_due")
        raise NoScorecardsDue("No enabled qualified scorecard sources are due")
    provider = provider or installed_provider()
    if set(provider.contracts) != set(TABLE_NAMES):
        raise ScorecardRefreshError("Installed provider does not expose the frozen scorecard tables")
    output_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as cleanup:
        prior_state = _stage_prior(
            output_dir,
            evidence,
            provider.contracts,
            download_prior,
            materialize=validate_readback is not None,
        )
        if isinstance(prior_state, PriorNativeBundle):
            cleanup.callback(shutil.rmtree, prior_state.directory, True)
            prior_rows, present, is_native_prior = None, None, True
        elif prior_state is None:
            prior_rows = {name: [] for name in provider.contracts}
            present = {name: False for name in provider.contracts}
            is_native_prior = False
        else:
            prior_rows, present, is_native_prior = prior_state
            if not is_native_prior and any(present.values()):
                provider.validate(prior_rows)
        return _run_refresh(
            output_dir,
            evidence=evidence,
            registry=registry,
            due=due,
            editions=editions,
            historical_backfill=historical_backfill,
            provider=provider,
            pdf_extractor=pdf_extractor,
            retain_extraction=retain_extraction,
            fetch_factory=fetch_factory,
            now=now,
            max_bytes=max_bytes,
            max_requests=max_requests,
            validate_acquisitions=validate_acquisitions,
            validate_readback=validate_readback,
            prior_state=prior_state,
            prior_rows=prior_rows,
            is_native_prior=is_native_prior,
        )


def _run_refresh(
    output_dir: Path,
    *,
    evidence: CaptureEvidence,
    registry: Path,
    due,
    editions,
    historical_backfill,
    provider,
    pdf_extractor,
    retain_extraction,
    fetch_factory,
    now: datetime,
    max_bytes: int,
    max_requests: int,
    validate_acquisitions,
    validate_readback,
    prior_state,
    prior_rows,
    is_native_prior: bool,
) -> tuple[Path, ...]:
    accepted, failed, selected_editions = {}, [], set()
    requested = set(editions)
    for source in due:
        adapter = provider.get_adapter(source.adapter)
        scope = evidence.for_source(
            source.publisher_id,
            source.evidence_policy,
            parser_version=adapter.parser_version,
            policy_decision_id=source.policy_decision_id,
        )
        receipts = {}

        def record(response, *, stage):
            receipt = scope.capture(response, stage=stage)
            receipts[receipt["capture_id"]] = receipt
            return receipt

        evidence.event(
            "scorecard-source-attempt",
            publisher_id=source.publisher_id,
            observed_at=now.isoformat(),
            qualification_id=source.qualification_id,
            historical_backfill=historical_backfill,
        )
        try:
            fetch_manager = (
                bounded_fetch(scope, max_bytes=max_bytes, max_requests=max_requests)
                if fetch_factory is bounded_fetch
                else fetch_factory(scope)
            )
            with fetch_manager as fetch:
                context = provider.context(
                    fetch=fetch,
                    capture=record,
                    evidence_policy=source.evidence_policy,
                    max_bytes=max_bytes,
                    max_requests=max_requests,
                    pdf_extractor=pdf_extractor,
                    retain_extraction=retain_extraction,
                )
                listed = tuple(adapter.list_scorecards(context))
                if len({e.scorecard_id for e in listed}) != len(listed):
                    raise provider.refusal("Publisher listing repeats edition identities")
                if not listed:
                    raise provider.refusal("An empty listing does not establish source deletion")
                selected = [
                    e
                    for e in listed
                    if (historical_backfill or e.is_current)
                    and (not requested or e.scorecard_id in requested or e.edition_id in requested)
                ]
                for edition in selected:
                    if Path(registry).resolve() == REGISTRY.resolve():
                        check_live_edition(source, edition)
                    selected_editions.update({edition.scorecard_id, edition.edition_id} & requested)
                    if edition.publisher_id != source.publisher_id:
                        raise provider.refusal("Publisher listing escaped its selected identity")
                    try:
                        edition_adapter = adapter.for_edition(edition) if hasattr(adapter, "for_edition") else adapter
                        if edition_adapter is not adapter:
                            scope.event(
                                "scorecard-edition-reader",
                                scorecard_id=edition.scorecard_id,
                                reader_parser_version=edition_adapter.parser_version,
                            )
                        acquired = edition_adapter.acquire_scorecard(edition, context)
                        _accept(acquired, edition, source, receipts, provider, edition_adapter.parser_version)
                        if evidence.retention_failure:
                            raise SourceEvidenceError("Source evidence retention failed")
                        if acquired.scorecard_id in accepted:
                            raise ScorecardRefreshError("One run cannot replace an edition more than once")
                        accepted[acquired.scorecard_id] = acquired
                        evidence.event(
                            "scorecard-scope-success",
                            publisher_id=source.publisher_id,
                            scorecard_id=acquired.scorecard_id,
                            snapshot_id=acquired.snapshot_id,
                            observed_at=now.isoformat(),
                        )
                    except (provider.refusal, ScorecardRefreshError, httpx.HTTPError) as error:
                        _fatal(error)
                        scope.refusal(error, stage="edition")
                        failed.append(edition.scorecard_id)
                        evidence.event(
                            "scorecard-scope-failure",
                            publisher_id=source.publisher_id,
                            scorecard_id=edition.scorecard_id,
                            reason_code="acquisition_refused",
                        )
        except (provider.refusal, ScorecardRefreshError, httpx.HTTPError) as error:
            _fatal(error)
            scope.refusal(error, stage="listing")
            failed.append(source.publisher_id + ":listing")
    if requested - selected_editions:
        failed.extend(sorted(requested - selected_editions))
        evidence.event("scorecard-selection-missing", edition_ids=sorted(requested - selected_editions))
    if evidence.retention_failure:
        raise SourceEvidenceError("Source evidence retention failed")
    if validate_acquisitions is not None:
        validate_acquisitions()
    if not accepted:
        evidence.event("scorecard-all-failed", failed_scopes=failed)
        raise ScorecardRefreshError("No complete scorecard edition was acquired; prior generation preserved")
    fresh = {name: [] for name in TABLE_NAMES}
    publisher_rows = {}
    for result in accepted.values():
        for name, rows in result.tables.items():
            if name == "scorecard_publishers":
                for row in rows:
                    # Publisher observations are independent of edition snapshots; latest observed row wins.
                    old = publisher_rows.get(row["publisher_id"])
                    if old is None or (row.get("observed_at") or "") > (old.get("observed_at") or ""):
                        publisher_rows[row["publisher_id"]] = row
            else:
                fresh[name].extend(rows)
    fresh["scorecard_publishers"] = list(publisher_rows.values())
    if isinstance(prior_state, PriorNativeBundle):
        provider.validate(fresh)
        paths = merge_family_slices(
            output_dir,
            prior_dir=prior_state.directory,
            fresh=fresh,
            replaced_publishers=set(publisher_rows),
            replaced_scorecards=set(accepted),
            contracts=provider.contracts,
            evidence=evidence,
        )
    else:
        assert prior_rows is not None
        merged = {}
        for name, contract in provider.contracts.items():
            scope_column = "publisher_id" if name == "scorecard_publishers" else "scorecard_id"
            replaced = set(publisher_rows) if name == "scorecard_publishers" else set(accepted)
            merged[name] = [row for row in prior_rows[name] if row[scope_column] not in replaced]
            merged[name].extend(fresh[name])
            current_keys = {contract.key(row) for row in fresh[name]}
            removed = [
                list(contract.key(row))
                for row in prior_rows[name]
                if row[scope_column] in replaced and contract.key(row) not in current_keys
            ]
            if removed:
                evidence.event(
                    "rows-retired",
                    table=name,
                    key=list(contract.identity),
                    rows=removed,
                    reason="complete-scorecard-replacement",
                )
        provider.validate(fresh if is_native_prior else merged)
        paths = write_family(output_dir, merged)
        verify_family_readback(output_dir, merged)
        if validate_readback is not None:
            validate_readback(prior_rows, merged)
    evidence.event(
        "scorecard-refresh",
        accepted_scopes=sorted(accepted),
        failed_scopes=failed,
        coverage="complete replacement result; requested source failures remain explicit",
    )
    return tuple(paths)
