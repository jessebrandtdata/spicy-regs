"""Installed subject/receipt declarations without build-time imports in serving."""
from functools import lru_cache
from importlib.resources import files
import json

#: A receipt-only log with no owning family. Each family's historical rows live in its own receipt member.
#: Readers select the family to find the log. A retry checkpoint has one owner and readers find it by name.
SHARED_LOG = "shared_log"
#: A dataset whose new generations publish without per-row ETL receipts (ss-vse3). New admission refuses the
#: dataset's receipts. Historical readers use the selected generation and its pinned policy.
RECEIPTS_RETIRED = "receipts_retired"
#: Every key a declaration may carry beside its descriptor; none is part of the policy a generation states.
MARKERS = frozenset({SHARED_LOG, RECEIPTS_RETIRED})


def is_shared_log(declared) -> bool:
    """Whether one installed declaration is a shared log; the marker on anything with a subject table is refused."""
    if SHARED_LOG not in declared:
        return False
    if declared[SHARED_LOG] is not True or declared.get("receipt_only") is not True:
        raise ValueError(f"Only a receipt-only dataset can be declared a shared log: {declared['dataset']}")
    return True


def is_receipts_retired(declared) -> bool:
    """Whether a dataset's receipts are retired, including receipt-only shared logs."""
    if RECEIPTS_RETIRED not in declared:
        return False
    if declared[RECEIPTS_RETIRED] is not True or type(declared.get("receipt_only")) is not bool:
        raise ValueError(f"Invalid receipt retirement marker: {declared['dataset']}")
    is_shared_log(declared)
    return True


def descriptor_of(declared) -> dict:
    """The policy a declaration states, its markers checked and left out: what generations and receipts carry."""
    if not is_receipts_retired(declared):
        is_shared_log(declared)
    return {key: value for key, value in declared.items() if key not in MARKERS}


@lru_cache(maxsize=1)
def _declarations():
    root = files("spicy_regs").joinpath("etl_policies")
    return {path.name.removesuffix(".json"): json.loads(path.read_text())
            for path in root.iterdir() if path.name.endswith(".json")}


@lru_cache(maxsize=1)
def descriptors():
    return {name: descriptor_of(declared) for name, declared in _declarations().items()}


@lru_cache(maxsize=1)
def shared_receipt_logs() -> frozenset[str]:
    """The receipt-only logs whose rows belong to each family's own receipt member."""
    return frozenset(name for name, declared in _declarations().items() if is_shared_log(declared))


@lru_cache(maxsize=1)
def retired_receipt_datasets() -> frozenset[str]:
    """The datasets whose receipts are retired, from their declarations' marker (:data:`RECEIPTS_RETIRED`)."""
    return frozenset(name for name, declared in _declarations().items() if is_receipts_retired(declared))


@lru_cache(maxsize=1)
def policies():
    from .etl_policy_registry import installed_policies
    return installed_policies()


def subject_tables(declared):
    registry = descriptors()
    return tuple(name for name in dict.fromkeys((*declared, *sorted(registry)))
                 if name not in registry or not registry[name]["receipt_only"])


def receipt_datasets():
    return tuple(name for name, policy in descriptors().items() if policy["receipt_only"])
