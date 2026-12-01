"""Today's Senate committee file through the shared walled-fetch ladder, when a run opts in (ss-ehci).

www.senate.gov answers ``cvc_member_data.xml`` with HTTP 403 to this Mac and to GitHub's runners (measured
2026-11-01 and 2026-11-08). Owner decision 2026-11-08: read it through the paid ladder, Zyte first and Firecrawl as
the fallback.

:class:`LadderCommitteeRosterAcquirer` is the chamber-file acquirer with one change: today's Senate file goes
through ``SourceAcquirer.capture_walled``, spicy-docs' ladder (one direct attempt on this acquirer's own client,
then one Zyte ``httpResponseBody`` call, then one Firecrawl ``rawBase64`` call, then the opt-in Zyte session rung:
Zyte's browser opens ``https://www.senate.gov/`` and fetches the file same-origin, returning the captured response
bytes; never a rendered page). The session rung is the one that served the file when measured on 2026-11-09; the
others answered 403, 520 and 500. It starts on request 4 and retries up to ``DEFAULT_SESSION_MAX_ATTEMPTS`` (3) times,
so the budget must allow ``3 + DEFAULT_SESSION_MAX_ATTEMPTS`` (6) requests (``ROSTER_BUDGET`` does) so transient
session failures can retry without being cut off silently. Every rung is
charged and paced on the same ``CommitteeRosterBudget`` as a direct capture, and each answer is held to the budget's
byte bound, the exact locator (``check_final_url``), the file's media types (``text/xml``/``application/xml``) and
the reader's own validation. A 2xx error or interstitial page (spicy-docs' one classifier, plus
:func:`is_senate_xml`) escalates to the next rung; the file under a wrong media type or locator stops the ladder.
The timeout is the budget's, per rung: the worst case across ``3 + DEFAULT_SESSION_MAX_ATTEMPTS`` requests is 6
requests (5 paid: up to 4 Zyte + 1 Firecrawl) and ~12.1 min wall time (3 x 120 s prior rungs + 360 s session retry
deadline with the rollup's ``ROSTER_BUDGET``). When every rung fails, ``CommitteeRosterRefusedError`` carries the
ladder's ``rung_outcomes`` and the run stops, as a direct refusal always has. The House file, and any archived
capture (``archived_at``), are read exactly as before.

The serving rung uses the shared ``source-serving-rung`` event, and ``senate-roster-rung-outcomes`` records
the ladder's per-attempt ``rung_outcomes`` on both success and refusal. The capture stage
``senate-cvc:<rung>`` and ``senate-roster-rung`` event remain for existing readers.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from spicy_docs.reading.error_pages import sniff
from spicy_docs.sources.congress.committee_rosters import (
    MEDIA_TYPES,
    SENATE_CVC_URL,
    CommitteeRosterAcquirer,
    CommitteeRosterError,
    CommitteeRosterRefusedError,
    CommitteeRosterUnavailableError,
    SenateRosterAcquisition,
    parse_senate_cvc,
)
from spicy_docs.sources.walled_fetch import RungOutcome
from spicy_docs.transport.source_acquirer import narrow_byte_limit

from spicy_regs.source_evidence import local_path_name
from spicy_regs.sources.senate_evidence import record_serving_rung


def _serialize_rung_outcomes(outcomes: Iterable[RungOutcome]) -> list[dict[str, str | None]]:
    """Serialize ladder rung outcomes for journal recording without exposing local machine paths."""
    return [
        {
            "transport": outcome.transport.value,
            "kind": outcome.kind,
            "detail": local_path_name(outcome.detail) if outcome.detail is not None else None,
        }
        for outcome in outcomes
    ]


def is_senate_xml(body: bytes) -> bool:
    """Whether a 2xx body is an XML file, not an (X)HTML page about it: the ``publisher_page`` of every senate.gov
    file read through the ladder, this committee file and the roll-call files (``senate_vote_ladder``) alike.

    spicy-docs' :func:`sniff` looks past a byte-order mark, an XML declaration, comments and a DOCTYPE to the root.
    """
    return sniff(body[:512]) == "xml"


class LadderCommitteeRosterAcquirer(CommitteeRosterAcquirer):
    """The chamber-file acquirer, reading today's Senate file through the walled-fetch ladder."""

    def __init__(self, *args: Any, evidence: Any = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.evidence = evidence

    def acquire_senate(
        self, *, max_bytes: int | None = None, archived_at: str | None = None
    ) -> SenateRosterAcquisition:
        if archived_at is not None:
            acquired = super().acquire_senate(max_bytes=max_bytes, archived_at=archived_at)
            record_serving_rung(
                self.evidence, acquired.capture, operation="senate-cvc",
                original_url=SENATE_CVC_URL, transport="internet_archive",
            )
            return acquired

        def parse(response, _limit):
            if not is_senate_xml(response.body):
                raise CommitteeRosterRefusedError(SENATE_CVC_URL) from ValueError(
                    "the ladder's answer is not the Senate's XML file"
                )
            return parse_senate_cvc(response.body)

        try:
            roster, capture, answer = self.capture_walled(
                SENATE_CVC_URL,
                media_types=MEDIA_TYPES,
                parse=parse,
                max_bytes=narrow_byte_limit(self.budget.max_bytes, max_bytes),
                unavailable=CommitteeRosterUnavailableError,
                context={"operation": "senate-cvc", "url": SENATE_CVC_URL},
                publisher_page=is_senate_xml,
                refusal=CommitteeRosterRefusedError,
                session_rung=True,
            )
        except CommitteeRosterError as error:
            outcomes = error.__dict__.get("rung_outcomes")
            if self.evidence is not None and outcomes is not None:
                self.evidence.event(
                    "senate-roster-rung-outcomes",
                    operation="senate-cvc",
                    original_url=SENATE_CVC_URL,
                    serving_rung=None,
                    provider_request_id=None,
                    rung_outcomes=_serialize_rung_outcomes(outcomes),
                )
            raise
        rung = answer.transport.value
        if self.evidence is not None:
            self.evidence.capture(
                capture, stage=f"senate-cvc:{rung}", transport=rung, provider_request_id=answer.request_id
            )
            self.evidence.event("senate-roster-rung", rung=rung, provider_request_id=answer.request_id,
                                sha256=capture.sha256, bytes=capture.byte_size)  # fmt: skip
        record_serving_rung(
            self.evidence, capture, operation="senate-cvc", original_url=SENATE_CVC_URL,
            transport=rung, provider_request_id=answer.request_id,
        )
        if self.evidence is not None:
            self.evidence.event(
                "senate-roster-rung-outcomes",
                operation="senate-cvc",
                original_url=SENATE_CVC_URL,
                serving_rung=rung,
                provider_request_id=answer.request_id,
                rung_outcomes=_serialize_rung_outcomes(getattr(answer, "rung_outcomes", ()) or ()),
            )
        return SenateRosterAcquisition(roster, capture, self.request_count, self.budget)
