"""Dated FR record keys, number-only references, the dockets an FR link names, a document's rule stage, withdrawn postings and the catch-all dockets.

SpicyDocs owns the source key and the comparison key a reference number reduces to
(dashes and case folded, the sequence's zero padding removed); RefSpec's number-only
matter IRIs are a separate vocabulary decision. No IRI minting happens here.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

from spicy_regs.ontology.common import JsonReadStats, canonical_json, iter_parquet_rows, parse_json_list


def record_id(row: dict) -> str:
    """Validate literal key fields with their owner and reuse its encoding."""
    from spicy_docs.sources.federal_register.native import classify_document, federal_register_source_record_id

    identity = {name: row.get(name) for name in ("document_number", "publication_date")}
    return federal_register_source_record_id(classify_document(identity))


def linked_docket_ids(value: object) -> tuple[str, ...]:
    """Every Regulations.gov docket id a Federal Register docket value names, in order; ``()`` for none.

    The Register writes most dockets behind a label ("Docket No. SSA-2010-0037"), which
    the syntax-only :func:`~spicy_regs.ontology.citations.normalize_regsgov_identifier`
    refuses: on the 2026-09-23 parents it joined 48,169 of 899,227 link rows to a
    Regulations.gov docket, and SpicyDocs' label-aware single reader 154,941. That reader
    keeps a ``-RULE``-family suffix and returns every held docket id but ``GSA-NA-2005``,
    which states no sequence and is no link value.

    SpicyDocs' plural reader answers the single reader's docket alone whenever there is
    one, and otherwise reads a longer label, a note after the docket, or a list ("Docket
    Nos. X and Y"). On the same parents it joins 160,397 link rows, 817 of them to several
    dockets, and loses no pair the single reader joined. Since 0.35.0 it also reads a
    docket named after prose ("Public Notice: X", "FAR Case 2017-014, Docket No. X"; owner
    ruling D1 of the 2026-09-26 drift audit), but not a former one ("formerly X") or a
    number behind another system's label ("File No. SR-…"): on the audit's parents that
    reads 432 of the 442 held pairs the prose rule missed, 169 of them from action
    documents (receipt ``drift-qualification-2026-09-26/regulatory/d1d2-fix/``). It reads
    shape, not existence, so callers join only the dockets Regulations.gov asserts.
    """
    from spicy_docs_citations.identifier_shapes import normalize_docket_references

    return normalize_docket_references(value)


def rule_stage(document_type: object, title: object) -> str | None:
    """The rule stage a document's own type and title state, or ``None``.

    Read the same way off a Federal Register row and a Regulations.gov document; a stage
    makes either one action evidence (fork delivery decisions 32 and 33), as a RIN does.
    A document carries a stage only when its source type is ``Rule`` or ``Proposed Rule``
    (casefolded, as the source spells ``document_type``; owner decision 56): a title-only
    reading made, on the 2026-09-26 live snapshot, 8,211 "final" and 7,929 "proposed" stage
    events of Supporting & Related Material documents, 4,835 "withdrawn" of Other documents
    ("withdrawal as attorney of record"), and 40,144 docket-less SEC SRO-notice proceedings
    of FR Notices ("Notice of Filing of Proposed Rule Change"). Within the two types the
    title refines: "withdraw" withdraws, "supplement" with "proposed" or "proposal"
    supplements, else a Rule is final and a Proposed Rule proposed.
    """
    kind = str(document_type or "").casefold()
    if kind not in ("rule", "proposed rule"):
        return None
    text = str(title or "").casefold()
    if "withdraw" in text:
        return "withdrawn"
    if "supplement" in text and ("proposed" in text or "proposal" in text):
        return "supplemental"
    return "final" if kind == "rule" else "proposed"


#: A 1994 Register title's typed suffix: "; Final Rule DEPARTMENT OF EDUCATION". The
#: agency name the title appends is spelled in capitals. Owner decision 59, and as amended
#: 2026-09-26 its section-marker variants: interim final and interim rules are Rules in the
#: Register's own taxonomy, and plurals and a comma-led marker are the same sections.
_UNCATEGORIZED_SUFFIX = re.compile(
    r"[;,] (Interim Final Rules?|Interim Rules?|Final Rules?|Proposed Rules?) [A-Z][A-Z0-9 &(),'/.-]*$"
)


def register_rule_stage(document_type: object, title: object) -> str | None:
    """The Register row's rule stage, an Uncategorized row typed from its title first.

    The Register left 32,645 rows (32,374 of them 1994's) ``Uncategorized Document``;
    their titles often append the action and the agency ("; Final Rule ENVIRONMENTAL
    PROTECTION AGENCY"). Only that suffix types a row, and only a Register row reads
    this way (owner decision 59): everything else stays :func:`rule_stage`'s plain
    typed reading.
    """
    if str(document_type or "").casefold() == "uncategorized document" and (
        match := _UNCATEGORIZED_SUFFIX.search(str(title or ""))
    ):
        document_type = "Proposed Rule" if match.group(1).startswith("Proposed") else "Rule"
    return rule_stage(document_type, title)


#: A title segment (between ``;``, ``:``, ``,`` or a dash with a space on either side) that is the
#: Register's correction phrasing: "Correction(s)", "Correcting Amendment(s)",
#: "Technical/Editorial/Miscellaneous Corrections", "Correction of/to/for …", "Technical Corrections
#: Relating to …", "Correction notice", or one ending "… technical correction(s)". Of the 6,958 Register
#: Rule and Proposed Rule titles saying "correct" on snapshot_9b2c770e, the bare substring also took
#: "Correctional Facilities", "Voluntary Fiduciary Correction Program", "Correction Action for SWMUs",
#: "Corrective Action" and "Reports of Corrections and Removals", which are rules, not corrections.
_CORRECTION_SEGMENT = re.compile(
    r"^(?:and\s+)?(?:(?:minor\s+)?editorial\s+|technical\s+|miscellaneous\s+|cfr\s+)?"
    r"(?:corrections?|correcting\s+amendments?)(?:\s+(?:and|of|to|for|notice|relating)\b.*)?$"
    r"|\btechnical\s+corrections?$"
)
#: The title's last segment may also end in the phrase ("…; Land Disposal Restrictions Correction",
#: "…; Proposed Correction"), except a Clean Air Act "error correction", which is a rule. Only the last:
#: "…; Updates and Corrections; and Export Controls on …" is a rule that also corrects.
_CORRECTION_ENDING = re.compile(r"(?<!error )\b(?:corrections?|correcting\s+amendments?)$")
_TITLE_SEGMENTS = re.compile(r"[;:,]|\s[-\u2013\u2014]|[-\u2013\u2014]\s")
#: A trailing docket or source note: "[W-99-10-I-A-2]", "(Federal Register Publication)", "(Original)".
_TRAILING_NOTE = re.compile(r"\s*(?:\[[^\]]*\]|\([^)]*\))$")


def _without_trailing_notes(text: str) -> str:
    """The text less trailing bracketed or parenthetical notes and closing punctuation."""
    previous = None
    while previous != text:
        previous = text
        text = _TRAILING_NOTE.sub("", text).rstrip(" .\"'\u201d\u2019")
    return text


def is_correction(title: object) -> bool:
    """Whether a title states the document is a correction, as the Register phrases one.

    Trailing notes are stripped first, from the title and from each segment, so "…; Correction
    [W-99-10-I-A-2]" and "…; Correction (Federal Register Publication)" read as corrections, and a
    dash with a space on one side splits too ("U.S. DOT/FAA - Correction -Airworthiness Directives").
    """
    text = _without_trailing_notes(" ".join(str(title or "").split()).casefold())
    segments = [_without_trailing_notes(segment.strip()) for segment in _TITLE_SEGMENTS.split(text)]
    return any(_CORRECTION_SEGMENT.search(segment) for segment in segments) or bool(
        _CORRECTION_ENDING.search(segments[-1])
    )


def extends_comment_period(title: object) -> bool:
    """Whether a title says its document extends or reopens a comment period.

    The lifecycle's ``comment_period`` form and the comment-period builder's extension links
    read this one rule. It misses "Extension of Time for Comments" phrasings (72 Register
    notices with a close date on the 2026-09-28 parents) and takes a few titles that only
    mention both words; an extension link also needs the RIN or citation the builder checks.
    """
    text = str(title or "").casefold()
    return "comment period" in text and ("exten" in text or "reopen" in text)


def document_form(stage: str | None, title: object) -> str | None:
    """A staged document's form: its :func:`rule_stage` refined by its own title's markers (decision 55).

    Within a final: ``correction`` (:func:`is_correction`), ``interim_final`` ("interim final"
    or "interim rule", the markers decision 59a types), ``direct_final``, else ``final``.
    Within a proposal: ``correction``, ``comment_period`` (a comment period extended or
    reopened), ``advance_proposed`` (an advance notice), else ``proposed``. Any other stage is
    its own form. The stage itself is never re-read: a title only names the kind of document
    the source's type already staged.
    """
    if stage not in ("proposed", "final"):
        return stage
    text = str(title or "").casefold()
    if is_correction(text):
        return "correction"
    if stage == "final":
        if "interim final" in text or "interim rule" in text:
            return "interim_final"
        return "direct_final" if "direct final" in text else "final"
    if extends_comment_period(text):
        return "comment_period"
    if "advance notice of proposed rulemaking" in text or "anprm" in text:
        return "advance_proposed"
    return "proposed"


def register_states_type(document_type: object, title: object) -> bool:
    """Whether a Register row states a type: any but ``Uncategorized Document`` or empty, or its suffix types it."""
    kind = str(document_type or "").casefold()
    if kind in ("", "uncategorized document"):
        return bool(kind) and _UNCATEGORIZED_SUFFIX.search(str(title or "")) is not None
    return True


def copy_of(row: dict, fr_index: "FederalRegisterIndex") -> str | None:
    """The one Register document a Regulations.gov document's own ``fr_doc_num`` resolves to, or ``None``."""
    cited = row.get("fr_doc_num")
    return resolved_id(fr_index.reference(str(cited))) if cited else None


def document_rule_stage(
    row: dict,
    register_copy: str | None,
    fr_stages: dict[str, str],
    fr_untyped: set[str] | frozenset[str] = frozenset(),
) -> str | None:
    """A Regulations.gov document's rule stage: the Register row's when it is a typed copy.

    ``register_copy`` is the document's :func:`copy_of`, resolved once by the caller. When
    that Register document states a type (:func:`register_states_type`), its stage under
    :func:`register_rule_stage` wins — Regulations.gov's looser typing loses (owner decision
    60; on the 2026-09-26 parents 3,863 docketed proceedings hung only on such copies, 3,857
    of them "Rule"-typed copies of Register Notices). A copy of a Register row that states
    no type (``fr_untyped``), and any other document, keeps its own type as
    :func:`rule_stage` reads it (decision 60 as amended 2026-09-26).
    """
    if register_copy is not None and register_copy not in fr_untyped:
        return fr_stages.get(register_copy)
    return rule_stage(row.get("document_type"), row.get("title"))


def withdrawn_posting(row: dict) -> bool:
    """Whether Regulations.gov flags this posting withdrawn, which makes it no evidence of its docket's rulemaking.

    The flag marks a posting the agency took back from the docket; it is not the agency withdrawing
    a rule, which the Register publishes as a document of its own. Of the 896 Rule and Proposed Rule postings
    flagged on documents generation 066964e8 (2026-10-03), the agencies' stated reasons are
    misfiled, duplicate, moved, replaced or posted in error, or none; 3 say the agency withdrew the
    action itself, and the Register's own documents carry each of those stages (receipt
    ``mcp-chaos-2026-10-02/round6/impl-C1/withdrawal_reasons.out``).
    """
    return str(row.get("withdrawn")).casefold() == "true"


#: Regulations.gov's Federal Register feed dockets, one per agency (``EPA_FRDOC_0001``).
_FRDOC_DOCKET = re.compile(r"[A-Z0-9]+_FRDOC_\d{4}")

#: Feed dockets agencies keep under ordinary ids: (family, id pattern, title pattern). Both must
#: match, the title whitespace-collapsed and casefolded, so a docket merely titled alike stays out.
#: Counts are the dockets each takes on the R5 re-audit's parents, and together no other.
_FEED_DOCKETS: tuple[tuple[str, re.Pattern[str], re.Pattern[str]], ...] = (
    (
        # DOT's modal feed dockets and TSA's copy (12): FAA-2013-0259, DOT-OST-2009-0092, ...
        "dot_miscellaneous",
        re.compile(r"(?:DOT-OST|FAA|FHWA|FMCSA|FRA|FTA|MARAD|NHTSA|PHMSA|SLSDC|TSA)-\d{4}-\d{4}"),
        re.compile(r"federal registers for applications, notices,? and orders - miscellaneous"),
    ),
    (
        # HHS's yearly publication dockets (4): HHS-OS-2022-0008 "HHS 2022 Publications", ...
        "hhs_publications",
        re.compile(r"HHS-OS-\d{4}-\d{4}"),
        re.compile(r"hhs \d{4} publications"),
    ),
    (
        # The DOE family's FDMS sandboxes (23): DOE-HQ, BPA, EERE, EIA, NNSA, SWPA and WAPA.
        "doe_fdms_sandbox",
        re.compile(r"(?:BPA|DOE-HQ|EERE|EIA|NNSA|SWPA|WAPA)-\d{4}(?:-OT)?-\d{4}"),
        re.compile(
            r"(?:title: )?this docket contains federal register notices from the "
            r"(?:doe )?(?:bpa|doe|eere(?:-ot)?|eia|nnsa|swpa|wapa) (?:fdms )?sandbox\.?"
        ),
    ),
    (
        # FAA's duplicates of the feed (1): FAA-2007-0004.
        "faa_duplicate_feed",
        re.compile(r"FAA-\d{4}-\d{4}"),
        re.compile(r"duplicate fr feed documents"),
    ),
)


def catch_all_docket(docket: str, title: object = None) -> bool:
    """Whether a normalized Regulations.gov docket is a Federal Register feed docket.

    A feed docket holds the FR documents of an agency's rulemakings. None of its documents,
    and no FR document naming it, is evidence of its own proceeding: their RINs, stages and
    citations belong to the rulemakings they post. It forms a proceeding only on a RIN it
    states itself; Regulations.gov types every ``_FRDOC_`` docket Rulemaking, so the type
    alone makes none (fork delivery decision 32 as amended, owner rulings 2026-09-26).

    ``_FRDOC_`` is the identifier alone: all 176 on the R5 re-audit's parents end
    ``_FRDOC_0001``; 155 of the 175 with documents are titled "Recently Posted ... Rules and
    Notices" and the rest are feeds titled after a document ("FR Pending Documents",
    "Temporary Holding Docket"). Their documents are FR documents (median 100%), they cite up
    to 1,324 distinct action notices (median 18), and through them they held 6,025 RINs, 7
    their own. The four :data:`_FEED_DOCKETS` families take 40 more by id and title (12 DOT,
    4 HHS, 23 DOE sandboxes, 1 FAA), 26 of them proceedings holding 774 RINs. No data test
    finds feeds: 50 or more cited action notices and no RIN of the docket's own also takes
    18 program series (FEMA flood elevations, the National Priorities List, NMFS in-season
    actions) (receipt ``frdoc-catchalls-2026-09-26/``).
    """
    if _FRDOC_DOCKET.fullmatch(docket):
        return True
    text = " ".join(str(title or "").split()).casefold()
    return any(ids.fullmatch(docket) and titles.fullmatch(text) for _, ids, titles in _FEED_DOCKETS)


#: The digits a document number ends on: its sequence, whatever separates it.
_SEQUENCE = re.compile(r"(\d+)\s*$")


def _sequence(number: str) -> str:
    match = _SEQUENCE.search(number)
    return match.group(1) if match else ""


def _padded(sequence: str) -> bool:
    return len(sequence) > 1 and sequence.startswith("0")


def _key_match_method(reference: str, held: str) -> str | None:
    """How a reference that shares a held number's comparison key matches it, or ``None``.

    ``folded_`` when the sequences are equal, so only dashes or case differ
    (``2018–28359`` for ``2018-28359``); ``unpadded_`` when one side's sequence has no
    leading zero (``2010-02394`` for ``2010-2394``, ``2013-123`` for ``2013-00123``). Two
    sequences both padded, to different widths (``2015-0674`` against ``2015-00674``), are
    refused: neither spelling is the unpadded number, and all five on the 2026-09-23 parents
    named another document.
    """
    ours, theirs = _sequence(reference), _sequence(held)
    if ours == theirs:
        return "folded_"
    if not _padded(ours) or not _padded(theirs):
        return "unpadded_"
    return None


class FederalRegisterIndex:
    """Resolve references against one held generation, retaining ambiguity.

    Built once per generation and shared by every rulemaking stage: each stage used to
    rebuild it (5.2 s, plus a 4.2 s ``record_id`` pass over the same rows).
    """

    def __init__(self, path: Path):
        from spicy_docs_citations.identifier_shapes import unpadded_federal_register_document_number

        self._unpadded = unpadded_federal_register_document_number
        # number -> publication_date -> dated record id, as read from the held rows.
        self.by_number: dict[str, dict[str, str]] = {}
        for row in iter_parquet_rows(path, columns=("document_number", "publication_date")):
            self.by_number.setdefault(row["document_number"], {})[row["publication_date"]] = record_id(row)
        # The comparison key -> the one held number that reduces to it; a key two held numbers
        # reduce to (five 1994-1997 pairs) is refused rather than chosen, even when a
        # reference's publication date would pick one: the date qualifies a number, and here
        # the number itself is in doubt.
        self._number_by_key: dict[str, str] = {}
        self._colliding_keys: dict[str, list[str]] = {}
        for number in self.by_number:
            key = self._unpadded(number)
            if key is None:
                continue
            held = self._number_by_key.setdefault(key, number)
            if held != number:
                self._colliding_keys.setdefault(key, [held]).append(number)
        # fr_docket_links path -> each row's dockets and its resolved reference; see docket_links.
        # Keyed on the path alone: an index must not outlive a rebuild of the file it cached.
        self._docket_links: dict[Path, list[tuple[tuple[str, ...], dict]]] = {}

    def record_id(self, row: dict) -> str:
        """The dated id of a row of the indexed table, validated once when the index was built."""
        held = self.by_number.get(str(row.get("document_number")), {}).get(str(row.get("publication_date")))
        return held if held is not None else record_id(row)

    def _candidates(self, number: str, publication_date: str | None) -> list[str]:
        candidates = sorted(self.by_number.get(number, {}).values())
        if publication_date:
            dated = record_id({"document_number": number, "publication_date": publication_date})
            return [dated] if dated in candidates else []
        return candidates

    def reference(self, number: str, publication_date: str | None = None) -> dict:
        """Classify a number (optionally dated) reference against this generation's held keys.

        The literal number is matched first. Only a number the generation does not hold is
        compared on SpicyDocs' comparison key, reducing both sides: dashes and case fold, and
        the sequence's zero padding goes (the Register pads every number from 2013;
        Regulations.gov pads older ones too, and writes en dashes). A key match is accepted
        as :func:`_key_match_method` says.

        ``status`` is ``missing`` when no match finds a record, ``ambiguous`` when the
        reference reaches more than one held record (by one number's several dates, or by
        a key two held numbers share, whatever the date), ``dated`` when the supplied
        publication date resolves it, and ``single_candidate_in_input`` when exactly one
        candidate is held and no date was supplied. A key match prefixes the status with
        its method (``folded_dated``, ``unpadded_single_candidate_in_input``, ...), so every
        row says how it resolved.
        """
        method: str | None = ""
        if number in self.by_number:
            candidates = self._candidates(number, publication_date)
        elif (key := self._unpadded(number)) is None or key not in self._number_by_key:
            candidates = []
        elif key in self._colliding_keys:
            candidates = sorted(
                identity for held in self._colliding_keys[key] for identity in self.by_number[held].values()
            )
        elif (method := _key_match_method(number, self._number_by_key[key])) is None:
            candidates = []
        else:
            candidates = self._candidates(self._number_by_key[key], publication_date)
        status = (
            "missing"
            if not candidates
            else "ambiguous"
            if len(candidates) > 1
            else f"{method}dated"
            if publication_date
            else f"{method}single_candidate_in_input"
        )
        return {
            "document_number": number,
            "publication_date": publication_date,
            "status": status,
            "candidate_ids": candidates,
        }

    def docket_links(self, path: Path) -> Iterator[tuple[str, dict]]:
        """Each docket an ``fr_docket_links`` row names, with that row's reference resolved here.

        A value naming several dockets (:func:`linked_docket_ids`) yields one pair per docket,
        each reference carrying its own docket as ``evidence_id`` and the row's document
        number, date and status otherwise; a value naming none, or a row with no number,
        yields nothing. So a stage keys a link by its (FR document, docket) pair, as it did
        when a value named one docket. Every docket-shaped value comes back: which dockets a
        stage trusts is its own join. Only the labels the document prints are read: a row the
        Register's regulations.gov link alone carries (``link_source``) is not a stage's
        evidence, which keeps the rulemaking tables as they were (whether it should be is a
        later decision).

        The table is read once per index and replayed to every stage that shares it, as the
        index itself is; the plural reader costs about twice the single one, which each stage
        used to run. In paired builds of the 2026-09-23 parents the four stages took 110.5 s
        reading once with the plural reader and 118.6 s reading per stage with the single
        (receipt ``docket-lists-2026-09-24``). The cache is keyed on ``path`` alone, so an
        index must not be reused after the links file at that path is rebuilt. Each reference
        is a fresh dict per pair, and its ``candidate_ids`` a tuple, since every stage shares it.
        """
        rows = self._docket_links.get(path)
        if rows is None:
            rows = self._docket_links[path] = []
            columns = ("docket_id", "document_number", "publication_date", "link_source")
            for row in iter_parquet_rows(path, columns=columns):
                if row.get("link_source") == "regulations_dot_gov_info":
                    continue
                if row.get("document_number") and (dockets := linked_docket_ids(row.get("docket_id"))):
                    reference = self.reference(str(row["document_number"]), row.get("publication_date"))
                    rows.append((dockets, {**reference, "candidate_ids": tuple(reference["candidate_ids"])}))
        for dockets, reference in rows:
            for docket in dockets:
                yield docket, {"source": "fr_docket_links", "evidence_id": docket, **reference}

    def proceeding_ids(self, row: dict, stats: JsonReadStats) -> tuple[set[str], list[dict]]:
        """Read dated keys; migrate old number-only rows only when unambiguous.

        The returned unresolved observations are candidates, never identities.
        Callers can retain them alongside their source proceeding's key.
        """
        column = "fr_document_ids_json" if row.get("fr_document_ids_json") is not None else "fr_document_numbers_json"
        values = (
            parse_json_list(
                row.get(column),
                stats=stats,
                table="proceedings",
                row_id=row.get("proceeding_id"),
                column=column,
            )
            or []
        )
        unresolved = (
            parse_json_list(
                row.get("unresolved_fr_references_json"),
                stats=stats,
                table="proceedings",
                row_id=row.get("proceeding_id"),
                column="unresolved_fr_references_json",
            )
            or []
        )
        if column == "fr_document_ids_json":
            return set(map(str, values)), unresolved
        resolved: set[str] = set()
        for value in values:
            reference = self.reference(str(value))
            if identity := resolved_id(reference):
                resolved.add(identity)
            else:
                unresolved.append({"source": "proceedings", "evidence_id": row.get("proceeding_id"), **reference})
        return resolved, unresolved


def references_json(references: list[dict]) -> str:
    """Keep each observation once when predecessors meet again on reruns."""
    by_value = {canonical_json(reference): reference for reference in references}
    return canonical_json([by_value[key] for key in sorted(by_value)])


def resolved_id(reference: dict) -> str | None:
    """The one candidate id, or ``None`` when the reference is missing or ambiguous."""
    candidates = reference["candidate_ids"]
    return candidates[0] if len(candidates) == 1 else None


def record_url(identity: str) -> str:
    """Dated publisher route; the number-only /d route can select another date."""
    number, day = identity.rsplit("@", 1)
    record_id({"document_number": number, "publication_date": day})
    return f"https://www.federalregister.gov/documents/{day.replace('-', '/')}/{number}"
