"""Prove the reviewed CT1-to-numbered Form 990 reposts while streaming 2020."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
from typing import TYPE_CHECKING, Any
from xml.etree.ElementTree import Element
from zipfile import BadZipFile, ZipFile
import zlib

from spicy_docs.reading.xml import parse_xml
from spicy_docs.sources import irs_form990 as source

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence


_BASE = f"{source.BASE_URL}2020/"
_CT1 = _BASE + "2020_TEOS_XML_CT1.zip"
# November 29, 2026 discovery and paired comparison receipts, workflow run 46274339850.
# Pins are the official URL, strong ETag, byte length and full SHA-256 where measured.
_ARCHIVES = {
    _CT1: ('"164afebf-600424500c9a8"', 374_013_631,
           "d19fe9f97901e38e8a722c227beffeba60cf641d96e86c73a56e57e5ec1cddc7"),
    _BASE + "download990xml_2020_2.zip": ('"180ef422-5df88d3f51590"', 403_633_186,
                                        "35ccda90567067def02848ac0b2e46f4cce36d8a66ae13de08846020a330e434"),
    _BASE + "download990xml_2020_3.zip": ('"17fdf4e4-5df890a737e40"', 402_519_268, None),
    _BASE + "download990xml_2020_4.zip": ('"18957b45-5df89432a6de8"', 412_449_605,
                                        "e0cf598125d68b0806eee1efc674879aaec06e030e2416cf546da042bcdde25e"),
    _BASE + "download990xml_2020_5.zip": ('"1843d23b-5df897b327050"', 407_097_915,
                                        "9363a539c115871aac52037580f7debb13386d84d1e257ffce0d7e2a8b2d0f13"),
    _BASE + "download990xml_2020_6.zip": ('"181883f2-5df89b1acf4e8"', 404_259_826,
                                        "5ad148174ef00927acfa3a16458909ddcb30538faf8ae7c8ab5ae41416e63db7"),
    _BASE + "download990xml_2020_8.zip": ('"9d37297-5df89fdafb268"', 164_852_375,
                                        "5dd964a3d3b8d843c11c532cad18789394f331da234ae11d40aafb05311c887e"),
}
# ZIP _3 was reviewed by range. Pin the exact members in CT1 and _3 as well as the archive headers.
_RANGE_PAIRS = {
    "202013009349300241": (
        "sha256:c462e5a37503550120c7831a0de0e93c7acdb6002380c868fef4402a353f8cdf",
        "sha256:4d28ce06b040d3c9d0394c84a8a8d31442adef7c428f2c08809e53c92760a5cd",
    ),
    "202013009349300616": (
        "sha256:41254274806f018d5e3e59c01bce574a1caa63b5bfeb98f19f28fccb3af53568",
        "sha256:421fded8128205d4637557c2d60582b0e57bb7a342581f3b4a3d57f70ca4e9b9",
    ),
    "202013009349301371": (
        "sha256:42d600fcd791291612a3abd537709b01c738b76cc7d23371b01bdfcda7a01c88",
        "sha256:8a296d05a43359a906210989a3fdcf07760b9ddef191eeccf481e3f603d5a62a",
    ),
}
_MAX_CT1_CANDIDATES = 12_401
_MAX_MEMBER_BYTES = 16 * 1024**2
_NS = f"{{{source.NAMESPACE}}}"
_BUILD_TS = _NS + "BuildTS"
_SECURITY = _NS + "FilingSecurityInformation"
_XML_SPACE = "{http://www.w3.org/XML/1998/namespace}space"
_XML_WHITESPACE = " \t\r\n"


def _ordered_tree(node: Element) -> tuple:
    return node.tag, sorted(node.attrib.items()), node.text, node.tail, tuple(map(_ordered_tree, node))


def _filing_digest(body: bytes, *, ct1: bool) -> bytes | None:
    root = parse_xml(body, max_bytes=_MAX_MEMBER_BYTES, error_type=source.IRS990Error,
                     label="IRS repost XML", max_depth=64)
    headers = root.findall(_NS + "ReturnHeader")
    if root.tag != _NS + "Return" or len(headers) != 1:
        return None
    header = headers[0]
    security = header.findall(_SECURITY)
    build = header.findall(_BUILD_TS)
    if len(build) != 1 or len(security) > (0 if ct1 else 1):
        return None

    # Drop the omitted children's indentation only in an element-only header.
    # Meaningful tails, including whitespace under xml:space, prevent proof.
    for child in build + security:
        if child.tail and (
            header.get(_XML_SPACE, root.get(_XML_SPACE)) == "preserve"
            or (header.text or "").strip(_XML_WHITESPACE)
            or any((sibling.tail or "").strip(_XML_WHITESPACE) for sibling in header)
        ):
            return None
        header.remove(child)
    data = json.dumps(_ordered_tree(root), separators=(",", ":"), ensure_ascii=False)
    return sha256(data.encode()).digest()


class Reviewed2020Reposts:
    """Keep one compact proof per admitted CT1 filing, and read only the current ZIP."""

    def __init__(self, evidence: CaptureEvidence, index_sha256: str):
        self._evidence = evidence
        self._index_sha256 = index_sha256
        self._ct1_archive: Mapping[str, Any] | None = None
        self._ct1_members: dict[str, tuple[str, str, bytes]] = {}
        self._archive: Mapping[str, Any] | None = None
        self._path: Path | None = None
        self._zip: ZipFile | None = None
        self._pairs: list[dict[str, str]] = []

    @contextmanager
    def archive(
        self,
        path: Path,
        descriptor: Mapping[str, Any],
        *,
        advertised: tuple[str, str | None, int | None],
        source_etag: str | None,
    ) -> Iterator[None]:
        url = descriptor["request_url"]
        pin = _ARCHIVES.get(url)
        if pin is None:
            yield
            return
        etag, size, digest = pin
        if (advertised != (url, etag, size) or source_etag != etag or descriptor["byte_size"] != size
                or (digest is not None and descriptor["response_sha256"] != "sha256:" + digest)):
            yield
            return

        self._archive = descriptor
        self._path = path
        try:
            yield
            if self._pairs:
                self._evidence.event(
                    "irs990-reviewed-2020-reposts",
                    submission_year=2020,
                    classification="reviewed_ct1_repost_two_header_fields",
                    index_sha256=self._index_sha256,
                    first_archive=self._ct1_archive,
                    repost_archive=descriptor,
                    pairs=self._pairs,
                )
        finally:
            if self._zip is not None:
                self._zip.close()
                self._zip = None
            self._archive = None
            self._path = None
            self._pairs.clear()

    @staticmethod
    def _qualified(record: Mapping[str, Any]) -> bool:
        return (
            record.get("submission_year") == record.get("archive_year") == record.get("index_year") == 2020
            and record.get("index_match") == "same_year"
            and record.get("return_type") == "990"
            and (record.get("native_index") or {}).get("RETURN_TYPE") == "990"
        )

    def _member_digest(self, name: str, raw_sha: str, *, ct1: bool) -> bytes | None:
        if self._path is None:
            return None
        try:
            if self._zip is None:
                self._zip = ZipFile(self._path)
            entry = self._zip.getinfo(name)
            if entry.file_size > _MAX_MEMBER_BYTES or entry.flag_bits & 1:
                return None
            body = source._read_zip_member(self._zip, entry, max_bytes=_MAX_MEMBER_BYTES)
            if "sha256:" + sha256(body).hexdigest() == raw_sha:
                return _filing_digest(body, ct1=ct1)
        except (BadZipFile, EOFError, KeyError, OSError, RuntimeError, ValueError, zlib.error):
            # A failed reread or comparison leaves the duplicate on the ordinary conflict path.
            pass
        return None

    def remember(self, record: Mapping[str, Any]) -> None:
        """Record proof only for the first filing admitted by the transform."""
        if (
            self._archive is None
            or self._archive["request_url"] != _CT1
            or len(self._ct1_members) >= _MAX_CT1_CANDIDATES
            or not self._qualified(record)
        ):
            return
        locator = record["source_locator"]
        name, raw_sha = locator["member_name"], locator["member_sha256"]
        if (digest := self._member_digest(name, raw_sha, ct1=True)) is not None:
            self._ct1_archive = self._archive
            self._ct1_members[record["object_id"]] = name, raw_sha, digest

    def prove(self, record: Mapping[str, Any]) -> bool:
        if self._archive is None or self._archive["request_url"] == _CT1 or not self._qualified(record):
            return False
        oid = record["object_id"]
        baseline = self._ct1_members.get(oid)
        if baseline is None:
            return False
        first_name, first_sha, first_digest = baseline
        locator = record["source_locator"]
        name, raw_sha = locator["member_name"], locator["member_sha256"]
        if _ARCHIVES[self._archive["request_url"]][2] is None and (
            _RANGE_PAIRS.get(oid) != (first_sha, raw_sha) or name != f"{oid}_public.xml" or first_name != name
        ):
            return False
        if self._member_digest(name, raw_sha, ct1=False) != first_digest:
            return False

        self._pairs.append({
            "object_id": oid,
            "first_member_name": first_name,
            "first_member_sha256": first_sha,
            "repost_member_name": name,
            "repost_member_sha256": raw_sha,
        })
        return True
