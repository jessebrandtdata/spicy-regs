"""Read the pinned RefSpec release on demand, without an import-time dependency."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import sqlite3
import stat
from collections.abc import Callable
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass
from functools import cache
from importlib import import_module
from importlib.metadata import version
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Lock
from time import monotonic
from types import ModuleType
from typing import Any, Literal
from urllib.parse import urlsplit
from weakref import finalize

from spicy_regs.identifiers import USC_DASH_SPELLINGS, explain_regulatory_identifier
from spicy_regs.runtime_bounds import checkpoint, remaining_timeout

REFSPEC_RELEASE_MANIFEST_SHA256 = "f785ec61333fbd80c38e7634b60be30e37b595c16bd257a7552e7652a911db24"
REFSPEC_RELEASE_URL = "https://data.spicygov.ai/refspec/latest.json"
REFSPEC_PACK_URL = f"https://data.spicygov.ai/refspec/releases/{REFSPEC_RELEASE_MANIFEST_SHA256}/vocabulary-pack.sqlite"
REFSPEC_PACK_SHA256 = "382f02d23bfb4aebaafaa1ca7187450dbf807fbd77b55698da57b68738fabf9c"

QUERY_MAX_LENGTH = 200  # AtlasVocabularyPack's published reader limit.
IDENTIFIER_MAX_LENGTH = 256
SCHEME_MAX_COUNT = 25
SCHEME_MAX_LENGTH = 256
PACK_PROFILE = "us-civic-core"
AGENCY_SCHEME = "urn:ref:atlas-resource-scheme:us-civic-agencies"
NAMED_LAW_SCHEME = "urn:ref:atlas-resource-scheme:usc-popular-names"
ConceptScope = Literal["named_law"]
_PACK_FILE = "vocabulary-pack.sqlite"
_CACHE_ROOT = Path("/tmp/refspec-pack")
_PACK_MAX_BYTES = 32 * 1024 * 1024
_READ_BYTES = 64 * 1024
_DOWNLOAD_TIMEOUT_SECONDS = 30.0
_PACK_LOCK_TIMEOUT_SECONDS = 2.0
_PACK_LOCK = Lock()
_NO_RUNTIME = "The optional RefSpec runtime is unavailable on this server."
_URI_ATOM = r"(?:[a-z0-9._~!$&'()*+,;=-]|%[0-9a-f]{2})"
_URI_PCHAR = rf"(?:{_URI_ATOM}|[:@])"
_URI_PART = rf"(?:{_URI_PCHAR}|/)"
_URI_QUERY_CHAR = rf"(?:{_URI_PART}|\?)"
_URI_FRAGMENT = rf"(?:\#{_URI_QUERY_CHAR}*)?"
_HTTP_URI = re.compile(
    rf"https?://(?:{_URI_ATOM}+|\[[a-z0-9:.%-]+\])(?::[0-9]+)?(?:/{_URI_PART}*)?"
    rf"(?:\?{_URI_QUERY_CHAR}*)?{_URI_FRAGMENT}",
    re.IGNORECASE | re.ASCII,
)
_URN = re.compile(
    rf"urn:[a-z0-9][a-z0-9-]{{0,30}}[a-z0-9]:{_URI_PCHAR}{_URI_PART}*"
    rf"(?:\?\+{_URI_PCHAR}(?:{_URI_PART}|\?(?!=))*)?"
    rf"(?:\?={_URI_PCHAR}{_URI_QUERY_CHAR}*)?{_URI_FRAGMENT}",
    re.IGNORECASE | re.ASCII,
)
# Used only to report degraded service, never to classify or explain a docket.
_POSSIBLE_FERC = re.compile(
    r"(?:FERC\s+)?(?:Docket\s+(?:No\.?\s+)?)?[A-Z]{2}[0-9]{2}-[0-9]+-[0-9]{3}"
    r"|FERC\s+(?:(?:Docket|Project)\s+(?:No\.?\s+)?)?P-[0-9]+(?:-[0-9]{3})?",
    re.IGNORECASE | re.ASCII,
)
_OMB_PREFIX = re.compile(r"OMB\b", re.IGNORECASE | re.ASCII)
_BARE_FR_OR_OMB = re.compile(rf"[0-9]{{4}}[-{re.escape(USC_DASH_SPELLINGS)}][0-9]{{4}}")


class PackAdmissionError(RuntimeError):
    """A pack could not be obtained or did not pass integrity checks."""


def _error(code: str, message: str) -> dict[str, Any]:
    return {"status": "error", "error": {"code": code, "message": message}}


def pack_busy() -> dict[str, Any]:
    return _error("pack_unavailable", "The RefSpec pack is busy. Try again.")


def _optional_module(name: str) -> ModuleType | None:
    try:
        return import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name != "refspec":
            raise
        return None


def _private_directory(path: Path) -> None:
    path.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise PackAdmissionError("The RefSpec cache directory must be private to the server user.")
    finally:
        os.close(fd)


class _PackCopy:
    """Check the same byte stream that is written, without reopening its source."""

    def __init__(self, digest: str, write: Callable[[bytes], int] | None):
        self.expected = digest
        self.write = write
        self.digest = hashlib.sha256()
        self.size = 0

    def append(self, chunk: bytes) -> None:
        checkpoint()
        self.size += len(chunk)
        if self.size > _PACK_MAX_BYTES:
            raise PackAdmissionError("The RefSpec pack exceeds the size limit.")
        self.digest.update(chunk)
        if self.write is not None:
            self.write(chunk)

    def verify(self) -> None:
        checkpoint()
        if self.digest.hexdigest() != self.expected:
            raise PackAdmissionError("The RefSpec pack SHA-256 does not match the configured pin.")


def _copy_file(path: Path, copy: _PackCopy, *, cache_entry: bool = False) -> None:
    # NONBLOCK prevents opening a FIFO from hanging before the regular-file check.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > _PACK_MAX_BYTES:
            raise PackAdmissionError("The RefSpec pack must be a regular file within the size limit.")
        if cache_entry and (info.st_mode & 0o222 or info.st_nlink != 1):
            raise PackAdmissionError("The RefSpec cache entry must be read-only and have exactly one link.")
        for chunk in iter(lambda: os.read(fd, _READ_BYTES), b""):
            copy.append(chunk)
        copy.verify()
    finally:
        os.close(fd)


async def _download(url: str, copy: _PackCopy, deadline: float) -> None:
    import httpx

    try:
        parsed = urlsplit(url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
            raise PackAdmissionError("The RefSpec pack URL must use HTTPS with no credentials or fragment.")
        headers = {"User-Agent": f"spicy-regs-mcp/{version('spicy-regs')}", "Accept-Encoding": "identity"}
        # A socket read timeout resets as data arrives. This deadline also
        # covers DNS, TLS, and headers that never finish arriving.
        async with asyncio.timeout(deadline - monotonic()), httpx.AsyncClient(
            headers=headers, timeout=5.0, follow_redirects=False,
        ) as client, client.stream("GET", url) as response:
            response.raise_for_status()
            async for chunk in response.aiter_raw():
                copy.append(chunk)
        if monotonic() >= deadline:
            raise TimeoutError
        copy.verify()
    except TimeoutError as exc:
        checkpoint()
        raise PackAdmissionError("The RefSpec pack download exceeded its time limit.") from exc
    except (httpx.HTTPError, httpx.InvalidURL, ValueError) as exc:
        raise PackAdmissionError("The pinned RefSpec pack could not be downloaded.") from exc


def _fetch(url: str, copy: _PackCopy) -> None:
    deadline = monotonic() + remaining_timeout(_DOWNLOAD_TIMEOUT_SECONDS)
    # This synchronous tool runs off the MCP event loop. Close its download
    # loop without waiting for a cancelled OS resolver call to finish.
    with closing(asyncio.new_event_loop()) as loop:
        try:
            loop.run_until_complete(_download(url, copy, deadline))
        finally:
            loop.run_until_complete(loop.shutdown_asyncgens())


def _admit_pack(root: Path, local_path: str | None, url: str, digest: str, write: Callable[[bytes], int]) -> None:
    directory = root / digest
    _private_directory(root)
    _private_directory(directory)
    cached = directory / _PACK_FILE
    try:
        _copy_file(cached, _PackCopy(digest, write), cache_entry=True)
    except FileNotFoundError:
        pass
    else:
        if local_path is not None:
            _copy_file(Path(local_path), _PackCopy(digest, None))
        return

    with NamedTemporaryFile(dir=directory, prefix=".incoming-", delete_on_close=False) as staging:
        copy = _PackCopy(digest, staging.write)
        if local_path is None:
            _fetch(url, copy)
        else:
            _copy_file(Path(local_path), copy)
        staging.flush()
        os.fchmod(staging.fileno(), 0o444)
        os.replace(staging.name, cached)
    _copy_file(cached, _PackCopy(digest, write), cache_entry=True)


@dataclass
class _OpenedPack:
    reader: Any


@cache
def _open_pack(local_path: str | None, url: str, digest: str) -> _OpenedPack | None:
    """Keep a separate, verified snapshot alive for every connection in the SQLite pool."""
    runtime = _optional_module("refspec.atlas.vocabulary_pack")
    if runtime is None:
        return None
    try:
        # Resolve the system temp parent, not the cache directory itself.
        parent = _CACHE_ROOT.parent.resolve(strict=True)
        with ExitStack() as cleanup:
            private = cleanup.enter_context(TemporaryDirectory(dir=parent, prefix=".refspec-snapshot-"))
            path = Path(private) / _PACK_FILE
            with path.open("xb") as snapshot:
                _admit_pack(parent / _CACHE_ROOT.name, local_path, url, digest, snapshot.write)
                snapshot.flush()
                os.fchmod(snapshot.fileno(), 0o444)
            _check_profile(path, digest)
            opened = _OpenedPack(runtime.AtlasVocabularyPack.open(path))
            cleanup.callback(opened.reader.close)
            finalize(opened, cleanup.pop_all().close)
            return opened
    except TimeoutError:
        raise
    except OSError as exc:
        raise PackAdmissionError("Cannot safely read or cache the RefSpec pack.") from exc
    except (runtime.VocabularyPackError, sqlite3.Error) as exc:
        raise PackAdmissionError("The verified RefSpec pack could not be opened.") from exc


def _check_profile(path: Path, digest: str) -> None:
    if digest == REFSPEC_PACK_SHA256:
        return  # The release pin already vouches for the default pack's profile.
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
        profile = conn.execute("SELECT value FROM pack_meta WHERE key = 'pack_profile'").fetchone()
    if profile != (PACK_PROFILE,):
        raise PackAdmissionError("The RefSpec pack is not a us-civic-core pack.")


def _valid_scheme_uri(scheme: str) -> bool:
    if not isinstance(scheme, str) or len(scheme) > SCHEME_MAX_LENGTH:
        return False
    if scheme[:4].lower() == "urn:":
        return _URN.fullmatch(scheme) is not None
    if not _HTTP_URI.fullmatch(scheme):
        return False
    try:
        parsed = urlsplit(scheme)
        port = parsed.port  # Validate bracketed hosts and port range.
        return bool(parsed.hostname) and port != 0
    except ValueError:
        return False


def lookup_concept(
    query: str, limit: int = 10, schemes: list[str] | None = None, *, scope: ConceptScope | None = None,
) -> dict[str, Any]:
    """Search the sealed civic vocabulary and return the reader's match tier and source pins."""
    if not isinstance(query, str) or not query.strip() or len(query) > QUERY_MAX_LENGTH:
        raise ValueError(f"query must be non-empty text of at most {QUERY_MAX_LENGTH} characters")
    if type(limit) is not int or not 1 <= limit <= 50:
        raise ValueError("limit must be an integer from 1 to 50")
    if scope == "named_law":
        if schemes is not None and schemes != [NAMED_LAW_SCHEME]:
            raise ValueError("named_law scope uses only the U.S. Code popular-names scheme")
        schemes = [NAMED_LAW_SCHEME]
    elif scope is not None:
        raise ValueError("scope must be named_law or omitted")
    if schemes is not None:
        if not isinstance(schemes, list) or not 1 <= len(schemes) <= SCHEME_MAX_COUNT:
            raise ValueError(f"schemes must be a list of 1 to {SCHEME_MAX_COUNT} scheme URIs, or omitted")
        if not all(_valid_scheme_uri(scheme) for scheme in schemes):
            raise ValueError(f"schemes must contain valid URN or HTTP(S) URIs of at most {SCHEME_MAX_LENGTH} characters")

    digest = os.environ.get("SPICY_REGS_REFSPEC_PACK_SHA256", REFSPEC_PACK_SHA256)
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        return _error("pack_unavailable", "The RefSpec pack pin must be a lowercase SHA-256 digest.")
    local_path = os.environ.get("SPICY_REGS_REFSPEC_PACK_PATH")
    url = os.environ.get("SPICY_REGS_REFSPEC_PACK_URL", REFSPEC_PACK_URL)
    try:
        if not _PACK_LOCK.acquire(timeout=remaining_timeout(_PACK_LOCK_TIMEOUT_SECONDS)):
            checkpoint()
            return pack_busy()
        try:
            checkpoint()
            pack = _open_pack(local_path, url, digest)
        finally:
            _PACK_LOCK.release()
    except PackAdmissionError as exc:
        return _error("pack_unavailable", str(exc))
    if pack is None:
        return _error("refspec_unavailable", _NO_RUNTIME)

    found = pack.reader.lookup_with_meta_sync(query, limit=limit, schemes=tuple(schemes) if schemes is not None else None)
    concepts = []
    for row in found["concepts"]:
        concept = {
            "id": row["id"], "label": row["label"], "scheme": row["scheme"], "definition": row["definition"],
            "score": row.get("score"),  # The lexical reader ranks results but does not publish a numeric score.
            "aliases": [label["text"] for label in row["labels"] if label["role"] == "alternate"],
            "transitions": row.get("agencySuccessors", []),
            "release": row.get("release"), "source_record": row.get("sourceRecord"),
        }
        if publisher_url := row.get("publisherUrl"):
            concept["publisher_url"] = publisher_url
        concepts.append(concept)
    guidance = {}
    if schemes == [NAMED_LAW_SCHEME] and concepts and found["tier"] not in {"exact", "identifier"}:
        guidance = {
            "clarification": "These are possible matches. Ask for the law's printed name or public law number.",
        }
    return {
        "status": "ok",
        "query": query, "corrected_query": found["correctedQuery"], "match_tier": found["tier"], "concepts": concepts,
        **guidance,
        "provenance": {
            "pack_profile": PACK_PROFILE, "pack_sha256": digest,
            "release_manifest_sha256": REFSPEC_RELEASE_MANIFEST_SHA256 if digest == REFSPEC_PACK_SHA256 else None,
            "release_url": REFSPEC_RELEASE_URL if digest == REFSPEC_PACK_SHA256 else None,
        },
    }


def discover_agency(resolution: dict[str, Any]) -> dict[str, Any]:
    """Add selectable federal agencies after an ordinary name misses exact lookup."""
    from spicy_regs.ontology import agencies
    from spicy_regs.vocabulary_mapping import FEDERAL_REGISTER, NAME

    query = resolution["identifier"].strip()
    if (resolution["namespace"] != NAME or resolution["status"] != "unmatched"
            or not 0 < len(query) <= QUERY_MAX_LENGTH):
        return resolution
    if any(row.get("reason") == "aliasRejectedByOwner" for row in resolution["registry_evidence"]["non_emissions"]):
        return resolution

    found = lookup_concept(query, 5, [AGENCY_SCHEME])
    if found["status"] == "error":
        return {**resolution, "name_discovery": found}
    choices = []
    for concept in found["concepts"]:
        prefix, _, native_id = concept["id"].rpartition(":")
        if prefix == agencies.FR_AGENCY_URN.rstrip(":") and re.fullmatch(r"[1-9][0-9]{0,8}", native_id):
            if (organization := agencies.organization_by_fr_id(int(native_id))) is not None:
                choices.append({"namespace": FEDERAL_REGISTER, "identifier": native_id, "name": organization["name"]})
    if not choices:
        return resolution
    return {
        **resolution,
        "status": "candidates",
        "name_discovery": {
            "candidates": choices,
            "match_tier": found["match_tier"],
            "provenance": found["provenance"],
            "guidance": "Select an agency, then look up its identifier with the original date.",
        },
    }


def explain_identifier(value: str) -> dict[str, Any]:
    """Explain one identifier using its structure or RefSpec's published evidence."""
    if not isinstance(value, str) or not value.strip() or len(value) > IDENTIFIER_MAX_LENGTH:
        raise ValueError(f"value must be non-empty text of at most {IDENTIFIER_MAX_LENGTH} characters")

    text = value.strip()
    if _BARE_FR_OR_OMB.fullmatch(text):
        return {
            "status": "ambiguous", "value": value,
            "possible_kinds": ["federal_register_document", "omb_control_number"],
            "statement": "Provide the printed label, for example FR Doc. or OMB Control No., with this number.",
        }
    if (answer := explain_regulatory_identifier(text)) is not None:
        return {"status": "explained", "value": value, "basis": "identifier_structure", **answer}

    runtime = _optional_module("refspec.registry.term_explanation")
    if _OMB_PREFIX.match(text):
        explain_omb = getattr(runtime, "explain_omb_control_number", None)
        if explain_omb is None:
            return {"value": value, **_error("refspec_unavailable", _NO_RUNTIME)}
        found = explain_omb(text)
        if found is not None and (inventory := found.omb_inventory) is not None:
            return {
                "status": "explained" if inventory.requests else "not_in_inventory",
                "value": value, "kind": found.kind, "subject": found.subject, "basis": "published_inventory",
                "statement": found.statement or (
                    f"OIRA's {inventory.report_date} Current Inventory lists no requests for {inventory.control_number}."
                ),
                "omb_inventory": asdict(inventory),
                **({"reason": found.unexplained_reason} if found.unexplained_reason else {}),
            }
    elif runtime is None and _POSSIBLE_FERC.fullmatch(text):
        return {"value": value, **_error("refspec_unavailable", _NO_RUNTIME)}
    found = runtime.explain_ferc_docket(text) if runtime is not None else None
    if found is None or found.ferc_docket_prefix is None:
        return {
            "status": "unrecognized", "value": value,
            "reason": found.unexplained_reason if found is not None else "unsupported_identifier",
        }
    return {
        "status": "explained", "value": value, "kind": found.kind, "subject": found.subject,
        "statement": found.statement, "basis": "published_prefix", "ferc_docket_prefix": asdict(found.ferc_docket_prefix),
    }
