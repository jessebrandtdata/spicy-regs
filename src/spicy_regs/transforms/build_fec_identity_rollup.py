"""Registry and raw-acquisition custody resolution for FEC identity/links rollups.

The producers that acquire (the committee walk and the two bulk master histories) get one durable ``capture_dir``,
resolved here and nowhere else: the ``capture_dir`` argument, else a non-empty ``FEC_CAPTURE_DIR``, else
``<evidence_dir>/raw``. A history table can instead rebuild offline from a retained ``selection`` (no HTTP), and a
committee walk can continue a refused attempt with ``resume``.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

BUILDERS = {
    "fec_committees": ("build_fec_committees", "build_fec_committees"),
    "fec_candidate_history": ("build_fec_candidate_history", "build_fec_candidate_history"),
    "fec_committee_history": ("build_fec_committee_history", "build_fec_committee_history"),
    "fec_source_catalog": ("build_fec_source_catalog", "build_fec_source_catalog"),
    "org_committee_links": ("build_org_committee_links", "build_org_committee_links"),
}
#: Producers that read from a publisher and so need durable raw storage.
ACQUIRING = frozenset({"fec_committees", "fec_candidate_history", "fec_committee_history"})
#: Producers that can rebuild from a retained master selection.
HISTORIES = frozenset({"fec_candidate_history", "fec_committee_history"})


def resolve_acquisition(table, builder_options, *, evidence_dir, forbidden_dir=None):
    """Validate selection/resume options and resolve durable raw storage before any directory is created."""
    selection, resume = builder_options.get("selection"), builder_options.get("resume")
    if selection is not None and table not in HISTORIES:
        raise ValueError("selection rebuilds only the candidate and committee history tables")
    if resume is not None and table != "fec_committees":
        raise ValueError("resume continues only a committee walk")
    if selection is not None and (builder_options.get("capture_dir") is not None or builder_options.get("evidence")):
        raise ValueError("A selection rebuild acquires nothing; pass neither capture_dir nor evidence")
    if selection is not None:
        path = Path(selection).resolve()
        try:
            with path.open("rb") as stream:
                digest = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
        except OSError:
            raise ValueError(f"FEC master selection is missing or unreadable: {selection}") from None
        builder_options["selection"] = path
        return {"route": "selection", "selection": {"path": str(path), "sha256": digest}}
    if table not in ACQUIRING:
        return None
    if resume is not None:
        attempt = Path(resume).resolve()
        if not (attempt / "checkpoint.json").is_file():
            raise ValueError(f"{resume} is not a retained committee attempt (no checkpoint.json)")
        builder_options["resume"] = attempt
    raw_default = (evidence_dir() if callable(evidence_dir) else evidence_dir) / "raw"
    capture_dir = Path(builder_options.get("capture_dir") or os.environ.get("FEC_CAPTURE_DIR") or raw_default).resolve()
    if forbidden_dir is not None and capture_dir.is_relative_to(Path(forbidden_dir).resolve()):
        raise ValueError("FEC acquisition storage must not be inside the receipt bundle")
    builder_options["capture_dir"] = capture_dir
    if resume is not None:
        return {"route": "resume", "capture_dir": str(capture_dir), "resume": str(builder_options["resume"])}
    return {"route": "refresh", "capture_dir": str(capture_dir)}
