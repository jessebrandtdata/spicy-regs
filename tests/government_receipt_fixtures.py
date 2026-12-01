"""Build receipt-era government artifacts for tests."""

import inspect
import json
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from typing import Any

from spicy_regs.transforms.government_receipts import BUILD_METADATA, POLICIES, _INHERITED, _digest, migrate_outputs

_ACTIVE: ContextVar[bool] = ContextVar("government_receipt_fixture", default=False)


def generation_receipt_args(paths: tuple[Path, ...]) -> dict[str, Any]:
    """Arguments forwarded unchanged to the shared generation writer."""
    directory = paths[0].parent
    metadata = json.loads((directory / BUILD_METADATA).read_text())
    for path in paths:
        if metadata["subjects"][path.stem]["sha256"] != _digest(path):
            raise ValueError("Government subject changed after receipt validation")
    receipts = Path(metadata["receipt_path"])
    if _digest(receipts) != metadata["receipt_sha256"]:
        raise ValueError("Government receipts changed after validation")
    return {
        "receipt_path": receipts,
        "receipt_policies": [POLICIES[path.stem] for path in paths],
        "receipt_generation_id": metadata["generation_id"],
    }


def receipt_builder(function=None, *, output_argument: str | None = None, dataset: str | None = None):
    """Adopt actual producers; nested family builders share the outer conversion."""

    def decorate(builder):
        signature = inspect.signature(builder)

        @wraps(builder)
        def build(*args, **kwargs):
            if _ACTIVE.get():
                return builder(*args, **kwargs)
            generation_id = kwargs.pop("receipt_generation_id", None)
            bound = signature.bind(*args, **kwargs)
            owner = bound.arguments.get("self")
            generation_id = generation_id or getattr(owner, "receipt_generation_id", None)
            evidence = bound.arguments.get("evidence") or getattr(owner, "source_evidence", None)
            token = _ACTIVE.set(True)
            inherited_token = _INHERITED.set({})
            try:
                result = builder(*args, **kwargs)
                paths = (
                    (Path(bound.arguments[output_argument]),)
                    if output_argument
                    else result
                    if isinstance(result, tuple)
                    else (result,)
                )
                migrate_outputs(
                    tuple(Path(path) for path in paths),
                    generation_id=generation_id,
                    datasets=(dataset,) if dataset else None,
                    evidence=evidence,
                )
                return result
            finally:
                _ACTIVE.reset(token)
                _INHERITED.reset(inherited_token)

        return build

    return decorate(function) if function is not None else decorate
