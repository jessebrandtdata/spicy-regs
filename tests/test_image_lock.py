"""The server image installs uv.lock's versions of every runtime package, and its build checks that it did.

Round 6 found the container running pydantic 2.13 while the lock and every test ran 2.12.5: the Dockerfile pinned
mcp and duckdb and left their dependencies to pip (corpora/mcp-chaos-2026-10-02/round6/phase3-review.md, item 1).
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
DOCKERFILE = ROOT / "deploy/cloudflare/Dockerfile"


def _lock_pins():
    spec = importlib.util.spec_from_file_location("lock_pins", ROOT / "deploy/cloudflare/lock_pins.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_image_installs_its_runtime_under_the_locks_constraints_and_checks_the_result():
    """Every pip install in the image is constrained by the lock or installs the project alone, and the build checks."""
    commands = " ".join(DOCKERFILE.read_text(encoding="utf-8").replace("\\\n", " ").splitlines())
    installs = re.findall(r"pip install ([^&;]*)", commands)
    assert installs, "the image installs nothing with pip"
    for arguments in installs:
        assert "-c " in arguments or arguments.split()[-1] == ".", arguments
        # A version or extra named here would bypass the lock: an extra's packages are not locked.
        assert not re.search(r"[=<>\[]", arguments.replace("-c ", "")), arguments
    assert "lock_pins.py check" in commands


def test_the_constraints_are_the_locked_versions_of_the_validation_packages():
    pins = dict(line.split("==") for line in _lock_pins().constraints(ROOT / "uv.lock").splitlines())
    assert (pins["pydantic"], pins["pydantic-core"], pins["mcp"], pins["duckdb"]) == ("2.12.5", "2.41.5", "2.2.0", "1.5.5")


def test_an_environment_installed_from_the_lock_passes_the_check():
    """This test environment is uv's frozen install of the same lock, so the image's check must accept it."""
    module = _lock_pins()
    assert module.mismatches(module.locked(ROOT / "uv.lock"), module.installed()) == []


def test_the_check_names_a_package_at_another_version_and_one_the_lock_does_not_hold():
    module = _lock_pins()
    installed = {"pydantic": "2.13.0", "uvloop": "0.21.0", "pip": "25.0", "mcp": "2.2.0"}
    assert module.mismatches(module.locked(ROOT / "uv.lock"), installed) == [
        "pydantic 2.13.0 is installed; uv.lock holds 2.12.5",
        "uvloop 0.21.0 is installed, and uv.lock does not hold it",
    ]


def test_refspec_is_separately_pinned_and_optional_in_the_local_environment():
    module = _lock_pins()
    locked = module.locked(ROOT / "uv.lock")
    assert "refspec" not in locked
    assert module.mismatches(locked, {}) == []
    assert module.mismatches(locked, {"refspec": "0.1.0.dev31"}) == []
    assert module.mismatches(locked, {"refspec": "0.1.0.dev29"}) == [
        "refspec 0.1.0.dev29 is installed; the vendored wheel pins 0.1.0.dev31",
    ]


def test_wheel_verification_refuses_modified_bytes_and_symlinks(tmp_path):
    module = _lock_pins()
    wheel = ROOT / "vendor/refspec-0.1.0.dev31-py3-none-any.whl"
    command = ["lock_pins.py", "verify-wheel"]
    assert module.main([*command, str(wheel)]) == 0
    wrong = tmp_path / wheel.name
    wrong.write_bytes(wheel.read_bytes() + b"tampered")
    assert module.main([*command, str(wrong)]) == 1
    wrong.unlink()
    wrong.symlink_to(wheel)
    assert module.main([*command, str(wrong)]) == 1
    assert module.main([*command, str(wheel.with_name("refspec-0.1.0.dev29-py3-none-any.whl"))]) == 1
    assert module.main(["lock_pins.py", "unknown", str(wheel)]) == 2


def test_image_verifies_the_wheel_before_pip_installs_it():
    wheel = "/app/vendor/refspec-0.1.0.dev31-py3-none-any.whl"
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    assert dockerfile.index(f"lock_pins.py verify-wheel {wheel}") < dockerfile.index(
        f"pip install --no-deps -c /app/lock/constraints.txt {wheel}"
    ) < dockerfile.index("lock_pins.py check /app/lock/uv.lock")


def test_image_uses_multistage_build_without_duplicate_source_or_wheels_in_runtime_stage():
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    stages = dockerfile.split("FROM python:3.12-slim")
    assert len(stages) == 3, "Expected builder + runtime stages"
    builder_stage, runtime_stage = stages[1], stages[2]
    assert "AS builder" in builder_stage
    assert "AS runtime" in runtime_stage
    assert "COPY --from=builder /usr/local/lib/python3.12/site-packages" in runtime_stage
    assert "COPY --from=builder /usr/local/bin/uvicorn" in runtime_stage
    for duplicated in ("COPY src ", "COPY data_dictionary ", "COPY packaging ", "COPY vendor/"):
        assert duplicated not in runtime_stage
    # Final runtime stage still verifies lock pins and live MCP runtime checks.
    assert "lock_pins.py check /app/lock/uv.lock" in runtime_stage
    assert "runtime_readers.py" in runtime_stage
    assert "refspec_smoke.py" in runtime_stage


def test_dockerfile_and_lock_pins_match_vendored_citations_wheel():
    import hashlib

    module = _lock_pins()
    req = module.local_wheel_requirement(ROOT / "uv.lock", "spicy-docs-citations").strip()
    wheel_rel, hash_flag = req.split(" --hash=sha256:")
    wheel = ROOT / wheel_rel
    assert wheel.name == "spicy_docs_citations-1.2.1-py3-none-any.whl"
    assert wheel.is_file()
    assert hashlib.sha256(wheel.read_bytes()).hexdigest() == hash_flag
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    assert f"COPY {wheel_rel} /app/vendor/" in dockerfile
