"""uv.lock's versions for the server image: pip constraints from the lock, and a check of what is installed.

    python lock_pins.py constraints uv.lock > constraints.txt
    python lock_pins.py check uv.lock
    python lock_pins.py verify-wheel refspec-0.1.0.dev30+spicygov.4-py3-none-any.whl

The image installs a few root packages with the constraints, so every package pip resolves for them is the locked
version, then ``check`` refuses any installed package the lock does not hold or holds at another version. Only pip
and the separately digest-pinned RefSpec wheel are outside the lock. It cannot see a missing package:
nothing is installed to differ. The Dockerfile's ordinary-tool smoke and import step cover that. Standard library
only, because it runs in the image.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat
import sys
import tomllib
from importlib import metadata
from pathlib import Path

#: Installed by the base image to install everything else; never imported by the server.
INSTALLER = frozenset({"pip"})
REFSPEC_VERSION = "0.1.0.dev30+spicygov.4"
REFSPEC_WHEEL_SHA256 = "491137f093ff3097afde578ce80e09ca8374ff96a393567ee315e118c416b4f4"


def _name(raw: str) -> str:
    """A distribution name in the normalized form uv.lock writes (PEP 503)."""
    return re.sub(r"[-_.]+", "-", raw).lower()


def _packages(lock: Path) -> list[dict]:
    with lock.open("rb") as stream:
        return tomllib.load(stream)["package"]


def locked(lock: Path) -> dict[str, str]:
    """Every package the lock holds, the project itself included, with its version."""
    return {_name(package["name"]): package["version"] for package in _packages(lock)}


def constraints(lock: Path) -> str:
    """One ``name==version`` line per package the lock takes from a registry, for ``pip install -c``."""
    return "".join(f"{_name(package['name'])}=={package['version']}\n"
                   for package in _packages(lock) if "registry" in package["source"])


def installed() -> dict[str, str]:
    """Every distribution installed in this interpreter, with its version."""
    return {_name(distribution.metadata["Name"]): distribution.version for distribution in metadata.distributions()}


def local_wheel_requirement(lock: Path, name: str) -> str:
    """The local wheel and hash pip must install, from the same lock used by uv."""
    for package in _packages(lock):
        if package["name"] == name and "path" in package["source"]:
            wheel, = package["wheels"]
            path = Path(package["source"]["path"])
            if wheel["filename"] == path.name:
                return f"{path} --hash={wheel['hash']}\n"
    raise ValueError(f"{name} has no matching local wheel in {lock}")


def mismatches(lock: dict[str, str], present: dict[str, str]) -> list[str]:
    """Each installed package the lock does not hold, or holds at another version, in plain words."""
    problems = []
    for name, version in sorted(present.items()):
        if name in INSTALLER:
            continue
        if name == "refspec":
            if version != REFSPEC_VERSION:
                problems.append(f"refspec {version} is installed; the vendored wheel pins {REFSPEC_VERSION}")
        elif name not in lock:
            problems.append(f"{name} {version} is installed, and uv.lock does not hold it")
        elif lock[name] != version:
            problems.append(f"{name} {version} is installed; uv.lock holds {lock[name]}")
    return problems


def verify_wheel(path: Path) -> None:
    """Refuse any wheel other than the exact vendored RefSpec release."""
    if path.name != f"refspec-{REFSPEC_VERSION}-py3-none-any.whl":
        raise ValueError("Unexpected RefSpec wheel filename")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("RefSpec wheel is not a regular file")
        digest = hashlib.sha256()
        for block in iter(lambda: os.read(fd, 64 * 1024), b""):
            digest.update(block)
    finally:
        os.close(fd)
    if digest.hexdigest() != REFSPEC_WHEEL_SHA256:
        raise ValueError("RefSpec wheel SHA-256 differs from the pin")


def main(argv: list[str]) -> int:
    if len(argv) == 4 and argv[1] == "local-wheel":
        sys.stdout.write(local_wheel_requirement(Path(argv[2]), argv[3]))
        return 0
    if len(argv) != 3 or argv[1] not in {"constraints", "check", "verify-wheel"}:
        print("Usage: lock_pins.py {constraints|check|verify-wheel} PATH or local-wheel LOCK NAME", file=sys.stderr)
        return 2
    command, lock = argv[1], Path(argv[2])
    if command == "verify-wheel":
        try:
            verify_wheel(lock)
        except OSError:
            print("Cannot safely open the vendored RefSpec wheel", file=sys.stderr)
            return 1
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return 1
        return 0
    if command == "constraints":
        sys.stdout.write(constraints(lock))
        return 0
    problems = mismatches(locked(lock), installed())
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
