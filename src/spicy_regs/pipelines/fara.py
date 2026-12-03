"""Capture DOJ FARA bulk exports (and optional PDFs) and build receipts-free generations."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit, urlunsplit

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.pipelines.raw_releases import inherit_read_index, open_raw, raw_original
from spicy_regs.source_evidence import JOURNAL, CaptureEvidence, stat_raw_blob
from spicy_regs.transforms.build_fara import SCHEMAS, build_fara_exports

FAMILY = "fara"
STAGE = "fara-export"
DOCUMENT_STAGE = "fara-document"
EVIDENCE_POLICY = "hash_only"
POLICY_DECISION_ID = "ss-3u95-fara-bulk-hash-only"


def parser_version() -> str:
    """Content-addressed parser version tying FARA builds to the installed ``spicy_docs.sources.fara`` module."""
    from spicy_docs.sources import fara as fara_source

    digest = hashlib.sha256(Path(fara_source.__file__).read_bytes()).hexdigest()
    return "fara-bulk-v2:sha256:" + digest


def _source_context(evidence: CaptureEvidence, *, policy: str = EVIDENCE_POLICY):
    if policy not in {"hash_only", "full"}:
        raise ValueError(f"Unsupported FARA evidence policy: {policy!r}")
    decision_id = POLICY_DECISION_ID if policy == "hash_only" else "ss-3u95-fara-explicit-full"
    return evidence.for_source(
        FAMILY,
        policy,
        parser_version=parser_version(),
        policy_decision_id=decision_id,
    )


def _documents(selection):
    from spicy_docs.sources.fara import document_url

    documents = selection.get("documents", {})
    if not isinstance(documents, dict):
        raise ValueError("FARA document selection must be keyed by production URL")
    for url, capture in documents.items():
        document_url(url)
        if capture["request_url"] != url:
            raise ValueError("FARA document capture differs from its selected locator")
        review = capture.get("review")
        if review is not None and (
            not isinstance(review, dict)
            or set(review) != {"status", "note", "original_sha256", "page", "image_sha256"}
            or review["status"] not in {"supports_registration_and_principal_label", "principal_label_differs"}
            or review["original_sha256"] != capture["response_sha256"]
            or type(review["page"]) is not int
            or review["page"] < 1
            or not isinstance(review["note"], str)
        ):
            raise ValueError("FARA visual review differs from its selected original")
    return documents


def _pdf(prefix: bytes) -> None:
    if not prefix.startswith(b"%PDF-"):
        raise ValueError("FARA document success shape is not a PDF")


def _retain_blob_in_store(store, path: Path, sha256: str, byte_size: int) -> None:
    if hasattr(store, "open_member") and stat_raw_blob(store, sha256, byte_size) is not None:
        return
    with path.open("rb") as stream:
        written = store.put_stream(iter(lambda: stream.read(1024 * 1024), b""), max_bytes=byte_size)
    if written.blob_ref != sha256 or written.byte_size != byte_size:
        raise ValueError("Downloaded FARA original differs from its journaled digest/size")


def _download_through_owner(
    owner,
    evidence: CaptureEvidence,
    download,
    *,
    stage: str,
    max_bytes: int,
    validate_url,
    store_dir: Path,
    transport=None,
) -> tuple[dict, Path]:
    from spicy_docs.transport.download import BoundedAcquirer

    retained = owner.transport(transport, stage=stage, max_bytes=max_bytes)
    with BoundedAcquirer(validate_url=validate_url, transport=retained, max_requests=6, timeout=120) as acquirer:
        result = download(acquirer, store_dir)
    events = [json.loads(line) for line in (evidence.artifact_dir / JOURNAL).read_text().splitlines()]
    received = [
        event
        for event in events
        if event["event"] == "capture"
        and event["stage"] == stage
        and event["sha256"] == result["sha256"]
        and event["byte_size"] == result["bytes"]
    ]
    if not received:
        raise ValueError("Downloaded original has no raw acquisition receipt")
    receipt = received[-1]
    downloaded_path = store_dir / result["blob_path"]
    if receipt["requested_url"] != result["url"]:
        target = urlsplit(receipt["requested_url"])
        owner.retain_file(
            downloaded_path,
            stage=stage,
            raw_source=True,
            original_location=result["url"],
            source_url=result["url"],
            observed_at=receipt["observed_at"],
            redirect_capture_id=receipt["capture_id"],
            redirect_url=urlunsplit((target.scheme, target.netloc, target.path, "", "")),
        )
    descriptor = {
        "request_url": result["url"],
        "response_sha256": receipt["sha256"],
        "observed_at": receipt["observed_at"],
        "byte_size": receipt["byte_size"],
    }
    return descriptor, downloaded_path


def capture_bulk(
    evidence: CaptureEvidence,
    *,
    download_dir: Path,
    registration_numbers=None,
    export_format: str = "xml",
    transport=None,
    policy: str = EVIDENCE_POLICY,
    retain_in_raw_archive: bool = False,
) -> tuple[list[dict], dict[str, Path]]:
    """Capture all four official DOJ FARA bulk exports once under ``policy='hash_only'`` by default.

    Decoupled from per-URL PDF downloads: no ZIP is opened or parsed during acquisition.
    """
    from spicy_docs.sources.fara import (
        EXPORT_KINDS,
        MAX_ZIP_BYTES,
        acquire_export,
        export_url,
        fara_scope,
        validate_cohort,
    )

    numbers = None if registration_numbers is None else validate_cohort(registration_numbers)
    download_dir = Path(download_dir)
    download_dir.mkdir(parents=True, exist_ok=True)
    owner = _source_context(evidence, policy=policy)
    scopes: list[dict] = []
    zip_paths: dict[str, Path] = {}
    for kind in EXPORT_KINDS:
        official = export_url(kind, export_format)

        def validate(url, expected=official):
            if url != expected:
                raise ValueError("FARA export URL differs from the selected production export")
            return url

        descriptor, path = _download_through_owner(
            owner,
            evidence,
            lambda acquirer, store, kind=kind: acquire_export(acquirer, kind, store=store, format=export_format),
            stage=STAGE,
            max_bytes=MAX_ZIP_BYTES,
            validate_url=validate,
            store_dir=download_dir,
            transport=transport,
        )
        if retain_in_raw_archive:
            _retain_blob_in_store(evidence.store, path, descriptor["response_sha256"], descriptor["byte_size"])
        scopes.append(fara_scope(descriptor, kind, numbers))
        zip_paths[kind] = path
    return scopes, zip_paths


def build_tables_from_paths(
    scopes: list[dict],
    zip_paths: dict[str, Path],
    output_dir: Path,
    *,
    evidence: CaptureEvidence | None = None,
    documents: dict | None = None,
) -> list[Path]:
    """Read each DOJ FARA bulk ZIP exactly once and write all five Parquet tables."""
    from spicy_docs.sources.fara import read_export, validate_scope

    parsed_exports = []
    populations: dict[str, dict[str, int]] = {}
    for raw_scope in scopes:
        scope = validate_scope(raw_scope)
        kind = scope["kind"]
        body = Path(zip_paths[kind]).read_bytes()
        result = read_export(body, scope=scope)
        populations[kind] = {key: value for key, value in result.items() if key != "rows"}
        parsed_exports.append((scope, result))

    files = build_fara_exports(parsed_exports, output_dir, documents=documents)
    if evidence is not None:
        evidence.event(
            "fara-population",
            populations=populations,
            document_selection_count=len(documents or {}),
            financial_extraction=False,
            association_limit="Exact source labels within a registrant; no native principal ID supplied",
        )
    return files


def acquire(
    registration_numbers=None,
    output_dir: Path = Path("fara-acquire"),
    *,
    document_urls=(),
    export_format: str = "xml",
    archive_root: Path | None = None,
    transport=None,
    evidence_policy: str = EVIDENCE_POLICY,
):
    """Capture production DOJ FARA bulk exports and optional selected PDFs into the local raw archive."""
    from spicy_docs.sources.fara import MAX_ZIP_BYTES, document_url, read_export

    output_dir = Path(output_dir)
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        with TemporaryDirectory(dir=evidence.directory, prefix="fara-download-") as scratch:
            scopes, zip_paths = capture_bulk(
                evidence,
                download_dir=Path(scratch),
                registration_numbers=registration_numbers,
                export_format=export_format,
                transport=transport,
                policy=evidence_policy,
                retain_in_raw_archive=True,
            )
            documents = {}
            if document_urls:
                # Only open RegistrantDocs when explicit PDF URLs were requested.
                owner = _source_context(evidence, policy=evidence_policy)
                scope = next(scope for scope in scopes if scope["kind"] == "RegistrantDocs")
                result = read_export(zip_paths["RegistrantDocs"].read_bytes(), scope=scope)
                listed = {row["fields"]["URL"] for row in result["rows"]}
                for url in document_urls:
                    if url not in listed or url in documents:
                        raise ValueError("FARA document is unlisted in the cohort or selected twice")
                    descriptor, pdf_path = _download_through_owner(
                        owner,
                        evidence,
                        lambda acquirer, store, url=url: acquirer.download(
                            document_url(url),
                            store=store,
                            max_bytes=MAX_ZIP_BYTES,
                            validate_prefix=_pdf,
                        ),
                        stage=DOCUMENT_STAGE,
                        max_bytes=MAX_ZIP_BYTES,
                        validate_url=document_url,
                        store_dir=Path(scratch),
                        transport=transport,
                    )
                    _retain_blob_in_store(
                        evidence.store,
                        pdf_path,
                        descriptor["response_sha256"],
                        descriptor["byte_size"],
                    )
                    documents[url] = descriptor
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return {"releases": scopes, "documents": documents}


def build(
    selection: dict,
    output_dir: Path,
    *,
    archive_root: Path | None = None,
    read_index: Path | None = None,
    evidence_policy: str = EVIDENCE_POLICY,
):
    """Rebuild from exact raw inputs in a single ZIP pass, admitting a receipts-free generation."""
    from spicy_docs.sources.fara import MAX_ZIP_BYTES, validate_scope

    output_dir = Path(output_dir)
    if output_dir.exists():
        raise ValueError("Use a fresh FARA build directory")
    output_dir.mkdir(parents=True)
    scopes = [validate_scope(value) for value in selection["releases"]]
    documents = _documents(selection)
    store = open_raw(archive_root)
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        read_snapshot = inherit_read_index(evidence, read_index)
        owner = _source_context(evidence, policy=evidence_policy)
        evidence.retain_bytes(json.dumps(selection, sort_keys=True).encode(), stage="fara-selection")
        zip_paths: dict[str, Path] = {}
        for scope in scopes:
            capture = scope["capture"]
            path = raw_original(store, capture["response_sha256"], capture["byte_size"])
            owner.retain_file(
                path,
                stage=STAGE,
                raw_source=True,
                original_location=capture["request_url"],
                observed_at=capture["observed_at"],
            )
            zip_paths[scope["kind"]] = path
        for url, capture in documents.items():
            path = raw_original(store, capture["response_sha256"], capture["byte_size"])
            if not 0 < capture["byte_size"] <= MAX_ZIP_BYTES:
                raise ValueError("FARA PDF exceeds the selected bound")
            with path.open("rb") as stream:
                _pdf(stream.read(8))
            owner.retain_file(
                path,
                stage=DOCUMENT_STAGE,
                raw_source=True,
                original_location=url,
                observed_at=capture["observed_at"],
            )
        files = build_tables_from_paths(scopes, zip_paths, output_dir, evidence=evidence, documents=documents)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=files,
            expected_keys=tuple(f"{name}.parquet" for name in SCHEMAS),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            read_snapshot=read_snapshot,
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    acquire_parser = sub.add_parser("acquire")
    acquire_parser.add_argument(
        "--registrant",
        action="append",
        default=None,
        help="Optional native registration number to filter to; omit for the full DOJ bulk export population",
    )
    acquire_parser.add_argument("--document-url", action="append", default=[])
    acquire_parser.add_argument("--format", choices=("xml", "csv"), default="xml", dest="export_format")
    acquire_parser.add_argument("--archive-root", type=Path)
    acquire_parser.add_argument("--evidence-policy", choices=("hash_only", "full"), default=EVIDENCE_POLICY)
    acquire_parser.add_argument("--output-dir", type=Path, required=True)
    acquire_parser.add_argument("--captures-out", type=Path, required=True)
    build_parser = sub.add_parser("build")
    build_parser.add_argument("--captures", type=Path, required=True)
    build_parser.add_argument("--output-dir", type=Path, required=True)
    build_parser.add_argument("--archive-root", type=Path)
    build_parser.add_argument("--read-index", type=Path)
    build_parser.add_argument("--evidence-policy", choices=("hash_only", "full"), default=EVIDENCE_POLICY)
    args = parser.parse_args()
    if args.command == "acquire":
        selected = acquire(
            args.registrant,
            args.output_dir,
            document_urls=args.document_url,
            export_format=args.export_format,
            archive_root=args.archive_root,
            evidence_policy=args.evidence_policy,
        )
        args.captures_out.write_text(json.dumps(selected, indent=2) + "\n")
        print(json.dumps({"captures": str(args.captures_out)}))
    else:
        artifact, evidence = build(
            json.loads(args.captures.read_text()),
            args.output_dir,
            archive_root=args.archive_root,
            read_index=args.read_index,
            evidence_policy=args.evidence_policy,
        )
        print(
            json.dumps({
                "generation": str(args.output_dir / "generation"),
                "artifactDigest": artifact.pin.artifact_digest,
                "sourceEvidence": str(evidence),
            })
        )


if __name__ == "__main__":
    main()
