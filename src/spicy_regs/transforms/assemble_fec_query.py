"""Shared FEC file digest helper."""

import hashlib
from pathlib import Path


def _sha(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
