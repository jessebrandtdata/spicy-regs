"""A detail body link that stays outside the captured publisher JSON."""

import re

DETAIL_TABLES = frozenset({"documents", "dockets", "document_attributes", "docket_attributes"})
SOURCE_SHA256 = "source_sha256"
SHA256_PATTERN = "sha256:[0-9a-f]{64}"


class RetainedDetail(dict):
    """Parsed detail from the same response whose exact bytes were retained."""

    def __init__(self, payload: dict, digest: str):
        if re.fullmatch(SHA256_PATTERN, digest) is None:
            raise ValueError("Retained regulations detail has an invalid SHA-256")
        super().__init__(payload)
        self.source_sha256 = digest


def detail_sha256(payload: dict) -> str | None:
    return payload.source_sha256 if isinstance(payload, RetainedDetail) else None
