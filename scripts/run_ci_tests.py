"""Partition default pytest tests; leaf-test-only PRs execute just changed files."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

PARTITION_COUNT = 8


def leaf_test_selection(event: str, base: str, head: str) -> tuple[list[str] | None, str]:
    """Select only independent offline test modules; uncertainty keeps the full suite."""
    if event != "pull_request":
        return None, "not a pull request"
    if not base or not head:
        return None, "missing diff revision"
    try:
        result = subprocess.run(
            ["git", "diff", "--name-status", "--no-renames", "-z", f"{base}...{head}"],
            check=True, capture_output=True, text=True,
        )
        fields = result.stdout.rstrip("\0").split("\0")
        if not result.stdout or len(fields) % 2:
            return None, "empty or ambiguous diff"
        paths = []
        for status, path in zip(fields[::2], fields[1::2], strict=True):
            if status not in {"A", "M"} or not re.fullmatch(r"tests/test_[A-Za-z0-9_]+\.py", path):
                return None, "change outside added or modified leaf tests"
            file = Path(path)
            if file.is_symlink() or not file.is_file() or "integration" in file.read_text():
                return None, "live test or unsupported test file"
            # Test modules also serve as shared helpers. Check both revisions so
            # removing an import does not hide that the old module was shared.
            for revision in (base, head):
                references = subprocess.run(
                    ["git", "grep", "-l", "-F", "-e", file.stem, revision, "--", "*.py"],
                    capture_output=True, text=True,
                )
                if references.returncode not in {0, 1}:
                    return None, "cannot determine test references"
                if any(name.partition(":")[2] != path for name in references.stdout.splitlines()):
                    return None, "test module is referenced by another Python file"
            paths.append(path)
        return sorted(paths), "only independent offline test modules changed"
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        return None, "cannot determine changed tests"


class Partition:
    def __init__(self, index: int, manifest_path: Path, changed_files=None, reason="full collection"):
        self.index = index
        self.manifest_path = manifest_path
        self.changed_files = changed_files
        self.reason = reason
        self.empty_leaf_partition = False
        self.selected_files: list[str] = []
        self.selected_nodeids: list[str] = []
        self.explicit_targets: list[str] = []

    def pytest_collection_modifyitems(self, config, items):
        import pytest

        original = list(items)
        collected_files = {item.nodeid.split("::", 1)[0] for item in original}
        if self.changed_files is not None and not set(self.changed_files) <= collected_files:
            self.changed_files = None
            self.reason = "changed file has no default tests; using full collection"
        selected, deselected = [], []
        for item in original:
            file = item.nodeid.split("::", 1)[0]
            partition = int.from_bytes(hashlib.sha256(file.encode()).digest(), "big") % PARTITION_COUNT
            affected = self.changed_files is None or file in self.changed_files
            (selected if affected and partition == self.index else deselected).append(item)
        self.selected_files = sorted({item.nodeid.split("::", 1)[0] for item in selected})
        self.selected_nodeids = [item.nodeid for item in selected]
        option = getattr(config, "option", None)
        self.explicit_targets = list(getattr(option, "file_or_dir", ()) or ())
        manifest = {"partition": self.index,
                    "partitionCount": PARTITION_COUNT,
                    "selectionMode": "leaf-tests" if self.changed_files is not None else "full",
                    "selectionReason": self.reason,
                    "changedTestFiles": self.changed_files,
                    "collectedNodeIds": [item.nodeid for item in original],
                    "selectedNodeIds": self.selected_nodeids}
        encoded = (json.dumps(manifest, sort_keys=True) + "\n").encode()
        self.manifest_path.write_bytes(encoded)
        print("CI_PARTITION " + json.dumps({"partition": self.index,
              "partitionCount": PARTITION_COUNT,
              "collected": len(original), "selected": len(selected),
              "manifest": str(self.manifest_path), "sha256": hashlib.sha256(encoded).hexdigest()},
              sort_keys=True), flush=True)
        if not selected and self.changed_files is None:
            raise pytest.UsageError("CI partition has no selected tests")
        self.empty_leaf_partition = not selected
        items[:] = selected
        config.hook.pytest_deselected(items=deselected)


def _split_xdist_args(pytest_args: list[str]) -> tuple[bool, list[str]]:
    """Detect active pytest-xdist worker flags and return non-xdist args for quiet collection."""
    uses_xdist = False
    collect_args: list[str] = []
    idx = 0
    while idx < len(pytest_args):
        arg = pytest_args[idx]
        if arg in {"-n", "--numprocesses"}:
            val = pytest_args[idx + 1] if idx + 1 < len(pytest_args) else ""
            if val and val != "0":
                uses_xdist = True
            idx += 2
            continue
        if arg.startswith("-n") and len(arg) > 2:
            val = arg[2:].lstrip("=")
            if val and val != "0":
                uses_xdist = True
            idx += 1
            continue
        if arg.startswith("--numprocesses="):
            val = arg.split("=", 1)[1]
            if val and val != "0":
                uses_xdist = True
            idx += 1
            continue
        if arg == "--dist":
            idx += 2
            continue
        if arg.startswith("--dist="):
            idx += 1
            continue
        # Strip verbosity/summary flags from Pass 1 so --collect-only -qq never dumps
        # collected nodeids (including multi-MB parametrized byte payloads) to CI stdout.
        if arg in {"--verbose", "--quiet"} or re.fullmatch(r"-[vq]+", arg):
            idx += 1
            continue
        if arg == "-r":
            idx += 2
            continue
        if arg.startswith("-r") and len(arg) > 2:
            idx += 1
            continue
        collect_args.append(arg)
        idx += 1
    return uses_xdist, collect_args


def _strip_explicit_targets(pytest_args: list[str], explicit_targets: list[str]) -> list[str]:
    """Remove explicit CLI test paths/nodeids from pytest_args without touching earlier option values."""
    if not explicit_targets:
        return list(pytest_args)
    remaining = list(reversed(explicit_targets))
    kept_rev: list[str] = []
    for arg in reversed(pytest_args):
        if remaining and arg == remaining[0]:
            remaining.pop(0)
            continue
        kept_rev.append(arg)
    kept = list(reversed(kept_rev))
    if kept and kept[-1] == "--":
        kept.pop()
    return kept


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("partition", type=int, choices=range(PARTITION_COUNT), nargs="?")
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--leaf-test-only", action="store_true",
                        help="Exit successfully only for an independent offline-test-only PR (no pytest import).")
    args, pytest_args = parser.parse_known_args()
    changed_files, reason = leaf_test_selection(
        os.environ.get("GITHUB_EVENT_NAME", ""), os.environ.get("CHANGE_BASE", ""), os.environ.get("CHANGE_HEAD", ""),
    )
    if args.leaf_test_only:
        print(reason, flush=True)
        return 0 if changed_files is not None else 1
    if args.partition is None:
        parser.error("partition is required")
    import pytest

    manifest = args.manifest or Path(f"ci-partition-{args.partition}.json")
    pytest.hookimpl(trylast=True)(Partition.pytest_collection_modifyitems)
    partition = Partition(args.partition, manifest, changed_files, reason)
    uses_xdist, collect_args = _split_xdist_args(pytest_args)
    if uses_xdist:
        # Collect once in-process with -qq (file counts only, never raw nodeids,
        # which can contain 1 MiB+ parametrized literals that stall CI log masking)
        # so Partition writes the exact manifest before xdist spawns workers.
        collect_rc = pytest.main(["--collect-only", "-qq", *collect_args], plugins=[partition])
        if collect_rc == pytest.ExitCode.NO_TESTS_COLLECTED and partition.empty_leaf_partition:
            return 0
        if collect_rc != 0:
            return collect_rc
        if not partition.selected_files:
            return 0
        if partition.explicit_targets:
            exec_args = _strip_explicit_targets(pytest_args, partition.explicit_targets)
            targets = (
                partition.selected_nodeids
                if any("::" in target for target in partition.explicit_targets)
                else partition.selected_files
            )
        else:
            exec_args = pytest_args
            targets = partition.selected_files
        return pytest.main(["--maxfail=1", *exec_args, *targets])
    result = pytest.main(["--maxfail=1", *pytest_args], plugins=[partition])
    if result == pytest.ExitCode.NO_TESTS_COLLECTED and partition.empty_leaf_partition:
        return 0
    return result


if __name__ == "__main__":
    raise SystemExit(main())
