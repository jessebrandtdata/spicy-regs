"""In-memory S3 fake for tests: conditional puts, multipart uploads, pagination; no credentials or network access."""

import base64
from collections import Counter
from datetime import datetime, timezone
from hashlib import md5, sha256
from io import BytesIO
import re
from threading import RLock

from botocore.exceptions import ClientError


#: The write time listed for an object a test seeded into ``objects`` directly.
_SEEDED = datetime(2026, 1, 1, tzinfo=timezone.utc)


def error(code):
    return ClientError({"Error": {"Code": code}}, "test")


def _parse_range(header: str, size: int) -> tuple[int, int]:
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", header)
    if match is None or (not match[1] and not match[2]):
        raise ValueError(f"Invalid Range header: {header!r}")
    if match[1]:
        start = int(match[1])
        end = min(int(match[2]), size - 1) if match[2] else size - 1
    else:
        suffix = int(match[2])
        if suffix <= 0:
            failure = error("InvalidRange")
            failure.response["Error"]["ActualObjectSize"] = str(size)
            raise failure
        start = max(0, size - suffix)
        end = size - 1
    if size == 0 or start >= size or end < start:
        failure = error("InvalidRange")
        failure.response["Error"]["ActualObjectSize"] = str(size)
        raise failure
    return start, end


def _md5(raw: bytes) -> bytes:
    return md5(raw, usedforsecurity=False).digest()


def _sha256_b64(raw: bytes) -> str:
    return base64.b64encode(sha256(raw).digest()).decode()


class Store:
    """Records successful put keys in order; ``before_put`` and ``corrupt_key`` are fault-injection hooks.

    ETags follow S3/R2: a single put's is its MD5, a multipart one hashes the
    part MD5s and appends the part count. ``reads`` counts full GETs per key and
    ``sent`` counts request-body bytes per key, so tests can assert transfer volume.
    ``modified`` holds each key's last write time, which listings report.
    ``checksums`` holds, for each key uploaded with a SHA-256 checksum, its part sizes (``None`` for a single put);
    HEAD with ``ChecksumMode="ENABLED"`` reports the checksum of the stored bytes over that layout, composite with a
    ``-N`` suffix for multipart, as S3 does. A copy keeps no checksum, as R2's CopyObject.
    """

    def __init__(self):
        self.objects = {}
        self.modified = {}
        self.etags = {}  # multipart ETags only; others derive from the stored bytes
        self.checksums = {}
        self.writes = []
        self.deletes = []
        self.copies = []
        self.uploads = {}
        self.reads = Counter()
        self.sent = Counter()
        self.before_put = None
        self.corrupt_key = None
        self._lock = RLock()

    def head_object(self, *, Bucket, Key, ChecksumMode=None):
        with self._lock:
            if Key not in self.objects:
                raise error("NoSuchKey")
            head = {"ContentLength": len(self.objects[Key]), "ETag": self._etag(Key)}
            if ChecksumMode == "ENABLED" and Key in self.checksums:
                raw, parts = self.objects[Key], self.checksums[Key]
                if parts is None:
                    head["ChecksumSHA256"] = _sha256_b64(raw)
                else:
                    digests, start = [], 0
                    for size in parts:
                        digests.append(sha256(raw[start:start + size]).digest())
                        start += size
                    head["ChecksumSHA256"] = f"{_sha256_b64(b''.join(digests))}-{len(parts)}"
            return head

    def _etag(self, key):
        return self.etags.get(key) or '"' + _md5(self.objects[key]).hex() + '"'

    def copy_object(self, *, Bucket, Key, CopySource, CopySourceIfMatch=None, **kwargs):
        source_key = CopySource["Key"]
        with self._lock:
            if source_key not in self.objects:
                raise error("NoSuchKey")
            if CopySourceIfMatch is not None and self._etag(source_key).strip('"') != str(CopySourceIfMatch).strip('"'):
                raise error("PreconditionFailed")
            if Key in self.objects:
                raise error("PreconditionFailed")
            self.objects[Key] = self.objects[source_key]
            self.etags.pop(Key, None)
            self.checksums.pop(Key, None)
            if source_key in self.etags:
                self.etags[Key] = self.etags[source_key]
            self.modified[Key] = datetime.now(timezone.utc)
            self.writes.append(Key)
            self.copies.append(Key)
            return {"CopyObjectResult": {"ETag": self._etag(Key)}}

    def get_object(self, *, Bucket, Key, Range=None, IfMatch=None):
        with self._lock:
            if Key not in self.objects:
                raise error("NoSuchKey")
            self.reads[Key] += 1
            etag = self._etag(Key)
            if IfMatch is not None and IfMatch != etag:
                raise error("PreconditionFailed")
            raw = self.objects[Key]
        if Range is None:
            return {"Body": BytesIO(raw), "ETag": etag, "ContentLength": len(raw)}
        start, end = _parse_range(Range, len(raw))
        return {
            "Body": BytesIO(raw[start:end + 1]),
            "ETag": etag,
            "ContentLength": end - start + 1,
            "ContentRange": f"bytes {start}-{end}/{len(raw)}",
            "ResponseMetadata": {"HTTPStatusCode": 206, "RetryAttempts": 0},
        }

    def put_object(self, *, Bucket, Key, Body, IfMatch=None, IfNoneMatch=None, ContentMD5=None, etag=None,
                   ChecksumSHA256=None, **kwargs):
        if self.before_put:
            self.before_put(Key)
        raw = Body.read() if hasattr(Body, "read") else Body
        if ContentMD5 is not None and ChecksumSHA256 is not None:
            raise error("InvalidRequest")  # R2: "You can only specify one non-default checksum at a time."
        if ContentMD5 is not None and ContentMD5 != base64.b64encode(_md5(raw)).decode():
            raise error("BadDigest")
        if ChecksumSHA256 is not None and ChecksumSHA256 != _sha256_b64(raw):
            raise error("BadDigest")
        with self._lock:
            self.sent[Key] += len(raw)
            if IfNoneMatch == "*" and Key in self.objects:
                raise error("PreconditionFailed")
            if IfMatch is not None and (Key not in self.objects or IfMatch != self._etag(Key)):
                raise error("PreconditionFailed")
            corrupted = bool(self.corrupt_key and Key.endswith(self.corrupt_key))
            if corrupted:
                raw = raw[:-1] + bytes([raw[-1] ^ 1])
            self.objects[Key] = raw
            self.etags.pop(Key, None)
            if etag and not corrupted:
                self.etags[Key] = etag
            self.checksums.pop(Key, None)
            if ChecksumSHA256 is not None:
                self.checksums[Key] = None  # or a test's part sizes: a composite on HEAD
            self.modified[Key] = datetime.now(timezone.utc)
            self.writes.append(Key)
            return {"ETag": self._etag(Key)}  # as S3/R2 answer a PUT: the hash of what was stored

    def delete_objects(self, *, Bucket, Delete):
        for item in Delete["Objects"]:
            self.delete_object(Bucket=Bucket, Key=item["Key"])
        return {}

    def delete_object(self, *, Bucket, Key):
        with self._lock:
            self.objects.pop(Key, None)
            self.deletes.append(Key)
        return {}

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix, Delimiter=None):
        # Two pages prove the adapter consumes the whole prefix listing.
        with self._lock:
            matched = [k for k in sorted(self.objects) if k.startswith(Prefix)]
            if Delimiter is None:
                listed = [{"Key": k, "Size": len(self.objects[k]), "LastModified": self.modified.get(k, _SEEDED)}
                          for k in matched]
                yield {"Contents": listed[:1]}
                yield {"Contents": listed[1:]}
                return
            contents = []
            common_prefixes: list[str] = []
            seen_prefixes: set[str] = set()
            for key in matched:
                rest = key[len(Prefix):]
                idx = rest.find(Delimiter)
                if idx == -1:
                    contents.append({
                        "Key": key,
                        "Size": len(self.objects[key]),
                        "LastModified": self.modified.get(key, _SEEDED),
                    })
                else:
                    cp = Prefix + rest[:idx + len(Delimiter)]
                    if cp not in seen_prefixes:
                        seen_prefixes.add(cp)
                        common_prefixes.append(cp)
        yield {"Contents": contents[:1], "CommonPrefixes": [{"Prefix": p} for p in common_prefixes[:1]]}
        yield {"Contents": contents[1:], "CommonPrefixes": [{"Prefix": p} for p in common_prefixes[1:]]}

    def create_multipart_upload(self, *, Bucket, Key, **kwargs):
        with self._lock:
            self.uploads[Key] = {}
        return {"UploadId": Key}

    def upload_part(self, *, Bucket, Key, UploadId, PartNumber, Body, ContentMD5, ChecksumSHA256=None):
        if ChecksumSHA256 is not None:
            raise error("NotImplemented")  # R2 on UploadPart, probe 2026-11-01
        part_md5 = _md5(Body)
        if ContentMD5 != base64.b64encode(part_md5).decode():
            raise error("BadDigest")
        with self._lock:
            assert PartNumber >= 1 and PartNumber not in self.uploads[Key]
            self.sent[Key] += len(Body)
            self.uploads[Key][PartNumber] = Body
        return {"ETag": '"' + part_md5.hex() + '"'}

    def complete_multipart_upload(self, *, Bucket, Key, UploadId, MultipartUpload, IfNoneMatch):
        with self._lock:
            part_map = self.uploads[Key]
            expected_numbers = list(range(1, len(part_map) + 1))
            assert sorted(part_map) == expected_numbers
            parts = [part_map[number] for number in expected_numbers]
            etag = f'"{md5(b"".join(_md5(part) for part in parts), usedforsecurity=False).hexdigest()}-{len(parts)}"'
            self.sent[Key] -= sum(map(len, parts))  # put_object below recounts the assembled bytes
        result = self.put_object(Bucket=Bucket, Key=Key, Body=b"".join(parts), IfNoneMatch=IfNoneMatch, etag=etag)
        with self._lock:
            self.uploads.pop(Key, None)
        return result

    def abort_multipart_upload(self, *, Bucket, Key, UploadId):
        with self._lock:
            self.uploads.pop(Key, None)


def download_generation(monkeypatch, generation, evidence, output, tables):
    """Exercise the real publication and download paths using an in-memory bucket."""
    import argparse
    from contextlib import contextmanager

    import httpx

    from spicy_regs import cli
    from spicy_regs.sources import publication

    store = Store()
    publication.publish_generation(
        generation, client=store, bucket="test", prior_index=publication.empty_index(),
        evidence_directories=(evidence,) if evidence is not None else (),
    )

    @contextmanager
    def stream(method, url, **kwargs):
        key = url.removeprefix("https://test/")
        yield httpx.Response(
            200 if key in store.objects else 404, content=store.objects.get(key, b""),
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(httpx, "stream", stream)
    monkeypatch.setenv("R2_PUBLIC_URL", "https://test")
    monkeypatch.delenv("SPICY_REGS_R2_URL", raising=False)
    monkeypatch.setattr(publication, "load_index", lambda _: publication.parse_index(store.objects[publication.INDEX_V2_KEY]))
    cli.cmd_download(argparse.Namespace(output_dir=output, types=list(tables), force=False))
    return output
