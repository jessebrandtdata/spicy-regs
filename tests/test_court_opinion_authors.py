"""Unit, integration, and live verification tests for federal court_opinions attribution."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.court_opinion_authors import (
    ATTRIBUTION_SCHEMA,
    JUDICIAL_POSITION_TYPES,
    NON_JUDICIAL_POSITION_TYPES,
    PINNED_COURT_PEOPLE_POSITIONS_URL,
    PINNED_COURT_PEOPLE_URL,
    PINNED_ENTITY_IDENTIFIERS_URL,
    PROSE_MENTION_SCHEMA,
    FederalJudgeRoster,
    extract_opinion_person_mentions,
    parse_author_str,
    resolve_federal_opinion_authors,
    sha256_text,
)

LEARNED_HAND_ENT = "person:1111111111111111"
AUGUSTUS_HAND_ENT = "person:2222222222222222"
POSNER_ENT = "person:3333333333333333"
OCONNOR_ENT = "person:4444444444444444"
DELGADO_ENT = "person:5555555555555555"
HEYBURN_ENT = "person:6666666666666666"
JUSTICE_ENT = "person:7777777777777777"
REYN_GARZA_ENT = "person:8888888888888888"
EMILIO_GARZA_ENT = "person:9999999999999999"
GELPI_ENT = "person:aaaaaaaaaaaaaaaa"
TANEY_ENT = "person:bbbbbbbbbbbbbbbb"
SMITH_SR_ENT = "person:cccccccccccccccc"
SMITH_JR_ENT = "person:dddddddddddddddd"
MAG_SMITH_ENT = "person:eeeeeeeeeeeeeeee"


def _sample_roster() -> FederalJudgeRoster:
    people = [
        {
            "person_id": "1352",
            "name_first": "Learned",
            "name_middle": "",
            "name_last": "Hand",
            "name_suffix": "",
            "date_dob": "1872-01-27",
            "date_dod": "1961-08-18",
            "is_alias_of_id": None,
        },
        {
            "person_id": "1351",
            "name_first": "Augustus",
            "name_middle": "Noble",
            "name_last": "Hand",
            "name_suffix": "",
            "date_dob": "1869-07-26",
            "date_dod": "1954-10-28",
            "is_alias_of_id": None,
        },
        # Alias row that MUST be excluded from active roster.
        {
            "person_id": "99999",
            "name_first": "Learned",
            "name_middle": "",
            "name_last": "Hand",
            "name_suffix": "",
            "date_dob": "1872-01-27",
            "date_dod": "1961-08-18",
            "is_alias_of_id": "1352",
        },
        {
            "person_id": "2606",
            "name_first": "Richard",
            "name_middle": "Allen",
            "name_last": "Posner",
            "name_suffix": "",
            "date_dob": "1939-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Law clerk with surname Posner on ca7: MUST be excluded as non-judicial.
        {
            "person_id": "77701",
            "name_first": "Eric",
            "name_middle": "",
            "name_last": "Posner",
            "name_suffix": "",
            "date_dob": "1965-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Un-terminated historical judge born 1916 (age-100 cap guard).
        {
            "person_id": "3582",
            "name_first": "George",
            "name_middle": "",
            "name_last": "Young",
            "name_suffix": "",
            "date_dob": "1916-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Retired SCOTUS Justice with NULL date_termination and set date_retirement.
        {
            "person_id": "2449",
            "name_first": "Sandra",
            "name_middle": "Day",
            "name_last": "O'Connor",
            "name_suffix": "",
            "date_dob": "1930-03-26",
            "date_dod": "2023-12-01",
            "is_alias_of_id": None,
        },
        # Compound surname + diacritic test (prd).
        {
            "person_id": "851",
            "name_first": "Pedro",
            "name_middle": "Alberto",
            "name_last": "Delgado Hernandez",
            "name_suffix": "",
            "date_dob": "1956-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        {
            "person_id": "1177",
            "name_first": "Gustavo",
            "name_middle": "A.",
            "name_last": "Gelpí",
            "name_suffix": "",
            "date_dob": "1965-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Numeric CourtListener suffix '2' -> 'ii'.
        {
            "person_id": "1442",
            "name_first": "John",
            "name_middle": "Gilpin",
            "name_last": "Heyburn",
            "name_suffix": "2",
            "date_dob": "1948-01-01",
            "date_dod": "2015-04-29",
            "is_alias_of_id": None,
        },
        # Judge whose real surname is "Justice".
        {
            "person_id": "1689",
            "name_first": "William",
            "name_middle": "Wayne",
            "name_last": "Justice",
            "name_suffix": "",
            "date_dob": "1920-02-25",
            "date_dod": "2009-10-13",
            "is_alias_of_id": None,
        },
        # Post-termination grace vs active sibling test (ca5 Garzas).
        {
            "person_id": "1163",
            "name_first": "Reynaldo",
            "name_middle": "G.",
            "name_last": "Garza",
            "name_suffix": "",
            "date_dob": "1915-07-07",
            "date_dod": "2004-09-14",
            "is_alias_of_id": None,
        },
        {
            "person_id": "1162",
            "name_first": "Emilio",
            "name_middle": "M.",
            "name_last": "Garza",
            "name_suffix": "",
            "date_dob": "1947-11-24",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # CL-only judge (valid court_people judge, NOT in spicyentities).
        {
            "person_id": "9965",
            "name_first": "Elaine",
            "name_middle": "D.",
            "name_last": "Kaplan",
            "name_suffix": "",
            "date_dob": "1955-12-18",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Missing date_start & corrupted year 0217-08-11 tests.
        {
            "person_id": "14438",
            "name_first": "Jason",
            "name_middle": "",
            "name_last": "Pulliam",
            "name_suffix": "",
            "date_dob": "1971-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        {
            "person_id": "14454",
            "name_first": "Michael",
            "name_middle": "",
            "name_last": "Allen",
            "name_suffix": "",
            "date_dob": "1967-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Chief Justice Taney (scotus titled query).
        {
            "person_id": "3166",
            "name_first": "Roger",
            "name_middle": "Brooke",
            "name_last": "Taney",
            "name_suffix": "",
            "date_dob": "1777-03-17",
            "date_dod": "1864-10-12",
            "is_alias_of_id": None,
        },
        # Suffix disambiguation + magistrate tie-breaker on same court.
        {
            "person_id": "5001",
            "name_first": "D.",
            "name_middle": "Brooks",
            "name_last": "Smith",
            "name_suffix": "sr",
            "date_dob": "1951-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        {
            "person_id": "5002",
            "name_first": "Thomas",
            "name_middle": "P.",
            "name_last": "Smith",
            "name_suffix": "jr",
            "date_dob": "1955-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
    ]

    positions = [
        # Learned Hand: active 1924-12-20, senior 1951-06-01, died 1961-08-18.
        {
            "person_id": "1352",
            "court_id": "ca2",
            "position_type": "jud",
            "date_start": "1924-12-20",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "1961-08-18",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "1951-06-01",
        },
        # Augustus Noble Hand: active 1928-01-18, senior 1953-06-30, died 1954-10-28.
        {
            "person_id": "1351",
            "court_id": "ca2",
            "position_type": "jud",
            "date_start": "1928-01-18",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "1954-10-28",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "1953-06-30",
        },
        # Alias position MUST be ignored because person 99999 has is_alias_of_id='1352'.
        {
            "person_id": "99999",
            "court_id": "ca2",
            "position_type": "jud",
            "date_start": "1924-12-20",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "1961-08-18",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        # Richard Posner on ca7 (1981..2017-09-02).
        {
            "person_id": "2606",
            "court_id": "ca7",
            "position_type": "jud",
            "date_start": "1981-12-01",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2017-09-02",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        # Non-judicial law clerk on ca7 (MUST NOT collide with Judge Posner).
        {
            "person_id": "77701",
            "court_id": "ca7",
            "position_type": "clerk",
            "date_start": "1991-01-01",
            "date_granularity_start": "%Y",
            "date_termination": "1992-01-01",
            "date_granularity_termination": "%Y",
            "date_retirement": None,
        },
        # Non-judicial NULL position_type on ca7 (MUST NOT enter roster).
        {
            "person_id": "77701",
            "court_id": "ca7",
            "position_type": None,
            "date_start": "1990-01-01",
            "date_granularity_start": "%Y",
            "date_termination": "1993-01-01",
            "date_granularity_termination": "%Y",
            "date_retirement": None,
        },
        # Open-ended zombie record born 1916 (capped at 2016-12-31).
        {
            "person_id": "3582",
            "court_id": "flmd",
            "position_type": "jud",
            "date_start": "1962-10-29",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": "1981-10-19",
        },
        # Sandra Day O'Connor on scotus (retired 2006-01-31, NULL termination).
        {
            "person_id": "2449",
            "court_id": "scotus",
            "position_type": "jud",
            "date_start": "1981-09-22",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": "2006-01-31",
        },
        # Puerto Rico judges.
        {
            "person_id": "851",
            "court_id": "prd",
            "position_type": "jud",
            "date_start": "2014-03-14",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        {
            "person_id": "1177",
            "court_id": "prd",
            "position_type": "jud",
            "date_start": "2006-08-03",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2021-10-19",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        # John Heyburn II on kywd with year-only termination granularity test.
        {
            "person_id": "1442",
            "court_id": "kywd",
            "position_type": "jud",
            "date_start": "1992-08-17",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2015-01-01",
            "date_granularity_termination": "%Y",
            "date_retirement": None,
        },
        # William Wayne Justice on txed.
        {
            "person_id": "1689",
            "court_id": "txed",
            "position_type": "jud",
            "date_start": "1968-06-07",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2009-10-13",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "1998-06-30",
        },
        # Reynaldo & Emilio Garza on ca5.
        {
            "person_id": "1163",
            "court_id": "ca5",
            "position_type": "jud",
            "date_start": "1979-07-13",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2004-09-14",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "1982-07-07",
        },
        {
            "person_id": "1162",
            "court_id": "ca5",
            "position_type": "jud",
            "date_start": "1991-05-30",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2015-01-01",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "2012-08-01",
        },
        # CL-only judge Elaine Kaplan on uscfc.
        {
            "person_id": "9965",
            "court_id": "uscfc",
            "position_type": "jud",
            "date_start": "2013-11-01",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        # Missing date_start & pre-1789 corrupted date_start (MUST be excluded).
        {
            "person_id": "14438",
            "court_id": "txwd",
            "position_type": "jud",
            "date_start": None,
            "date_granularity_start": "",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        {
            "person_id": "14454",
            "court_id": "cavc",
            "position_type": "jud",
            "date_start": "0217-08-11",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        # Chief Justice Taney on scotus.
        {
            "person_id": "3166",
            "court_id": "scotus",
            "position_type": "jud",
            "date_start": "1836-03-15",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "1864-10-12",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        # Two active Smiths on pawd (District Judge Sr. + Magistrate Judge Jr.).
        {
            "person_id": "5001",
            "court_id": "pawd",
            "position_type": "jud",
            "date_start": "1988-10-17",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2002-09-23",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        {
            "person_id": "5002",
            "court_id": "pawd",
            "position_type": "mag",
            "date_start": "1995-01-01",
            "date_granularity_start": "%Y",
            "date_termination": "2010-01-01",
            "date_granularity_termination": "%Y",
            "date_retirement": None,
        },
    ]

    entity_ids = [
        {"source_system": "courtlistener_person", "source_identifier": "1352", "person_id": LEARNED_HAND_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1351", "person_id": AUGUSTUS_HAND_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "2606", "person_id": POSNER_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "2449", "person_id": OCONNOR_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "851", "person_id": DELGADO_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1177", "person_id": GELPI_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1442", "person_id": HEYBURN_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1689", "person_id": JUSTICE_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1163", "person_id": REYN_GARZA_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1162", "person_id": EMILIO_GARZA_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "3166", "person_id": TANEY_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "5001", "person_id": SMITH_SR_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "5002", "person_id": SMITH_JR_ENT},
        # Non-CourtListener identifier must be ignored.
        {"source_system": "bioguide", "source_identifier": "1352", "person_id": "person:ffffffffffffffff"},
    ]
    return FederalJudgeRoster.from_rows(people, positions, entity_ids)


def test_position_type_sets_are_strictly_disjoint() -> None:
    assert JUDICIAL_POSITION_TYPES.isdisjoint(NON_JUDICIAL_POSITION_TYPES)
    for forbidden in ("clerk", "prac", "ada", "legis", "prof", "pres"):
        assert forbidden not in JUDICIAL_POSITION_TYPES


def test_ca2_learned_and_augustus_hand_ambiguity_and_disambiguation() -> None:
    roster = _sample_roster()

    # 1940: BOTH Learned Hand (1924..1961) and Augustus Noble Hand (1928..1954) active on ca2 -> AMBIGUOUS!
    amb = roster.resolve_author_str("Hand", "ca2", "1940-06-10")
    assert amb.author_resolution_status == "ambiguous"
    assert amb.author_resolution_method == "roster_ambiguous_active"
    assert amb.author_candidate_count == 2
    assert amb.author_person_id is None
    assert amb.author_courtlistener_person_id is None

    # Initial / full / comma-inverted queries cleanly disambiguate even during overlap!
    res_l = roster.resolve_author_str("L. Hand", "ca2", "1940-06-10")
    assert res_l.author_resolution_status == "resolved"
    assert res_l.author_person_id == LEARNED_HAND_ENT
    assert res_l.author_courtlistener_person_id == "1352"
    assert res_l.author_candidate_count == 1

    res_a = roster.resolve_author_str("Hand, Augustus N.", "ca2", "1940-06-10")
    assert res_a.author_resolution_status == "resolved"
    assert res_a.author_person_id == AUGUSTUS_HAND_ENT
    assert res_a.author_courtlistener_person_id == "1351"

    # 1926 (before Augustus joined ca2): bare "Hand" uniquely resolves to Learned Hand (alias 99999 excluded!).
    res_1926 = roster.resolve_author_str("Hand", "ca2", "1926-06-01")
    assert res_1926.author_resolution_status == "resolved"
    assert res_1926.author_person_id == LEARNED_HAND_ENT

    # 1955 (after Augustus died 1954-10-28; Learned active as Senior Judge until 1961): uniquely Learned Hand!
    res_1955 = roster.resolve_author_str("Hand", "ca2", "1955-06-24")
    assert res_1955.author_resolution_status == "resolved"
    assert res_1955.author_person_id == LEARNED_HAND_ENT


def test_visiting_judge_nil_abstention_and_clerk_exclusion() -> None:
    roster = _sample_roster()

    # Posner on ca7 resolves uniquely even while law clerk Eric Posner is on ca7 in 1991!
    res_ca7 = roster.resolve_author_str("Posner", "ca7", "1991-06-15")
    assert res_ca7.author_resolution_status == "resolved"
    assert res_ca7.author_person_id == POSNER_ENT
    assert res_ca7.author_candidate_count == 1

    # Posner sitting by designation on ca2 MUST abstain as NIL (never force-linked across courts!).
    visiting = roster.resolve_author_str("Posner", "ca2", "1991-06-15")
    assert visiting.author_resolution_status == "nil"
    assert visiting.author_resolution_method == "roster_no_active_match"
    assert visiting.author_person_id is None
    assert visiting.author_courtlistener_person_id is None
    assert visiting.author_candidate_count == 0


def test_per_curiam_and_structured_author_id_handling() -> None:
    roster = _sample_roster()

    # Per curiam without author_id MUST NOT resolve even if author_str names an active judge.
    pc = roster.resolve_opinion(
        author_id=None,
        author_str="Posner",
        court_id="ca7",
        date_filed="1995-05-01",
        per_curiam=True,
    )
    assert pc.author_resolution_status == "nil"
    assert pc.author_resolution_method == "per_curiam"
    assert pc.author_person_id is None
    assert pc.author_candidate_count == 0

    # Structured author_id mapped in spicyentities -> 'structured' + person:<16 hex>.
    st = roster.resolve_opinion(
        author_id="2606",
        author_str="",
        court_id="ca7",
        date_filed="1995-05-01",
        per_curiam=False,
    )
    assert st.author_resolution_status == "structured"
    assert st.author_resolution_method == "structured_author_id"
    assert st.author_person_id == POSNER_ENT
    assert st.author_courtlistener_person_id == "2606"

    # Structured author_id for CL-only judge -> 'structured' with NULL author_person_id and valid CL ID.
    st_cl = roster.resolve_opinion(
        author_id="9965",
        author_str="Kaplan",
        court_id="uscfc",
        date_filed="2015-05-01",
        per_curiam=False,
    )
    assert st_cl.author_resolution_status == "structured"
    assert st_cl.author_resolution_method == "structured_author_id_cl_only"
    assert st_cl.author_person_id is None
    assert st_cl.author_courtlistener_person_id == "9965"

    # Structured alias author_id redirects cleanly to canonical judge.
    st_alias = roster.resolve_structured_author("99999")
    assert st_alias.author_resolution_status == "structured"
    assert st_alias.author_resolution_method == "structured_author_id_alias"
    assert st_alias.author_person_id == LEARNED_HAND_ENT
    assert st_alias.author_courtlistener_person_id == "1352"


def test_tenure_edge_cases_senior_scotus_grace_cap_and_missing_dates() -> None:
    roster = _sample_roster()

    # Senior Article III judge (William Wayne Justice took senior status 1998-06-30, died 2009-10-13)
    # remains active on txed in 2003, AND real surname "Justice" is NOT stripped!
    res_justice = roster.resolve_author_str("Justice", "txed", "2003-04-10")
    assert res_justice.author_resolution_status == "resolved"
    assert res_justice.author_person_id == JUSTICE_ENT

    # Bare "Judge" on cit (no judge with surname Judge) abstains cleanly as NIL.
    assert roster.resolve_author_str("Judge", "cit", "1988-01-12").author_resolution_status == "nil"

    # Retired SCOTUS Justice (O'Connor retired 2006-01-31): matches before, NIL years after.
    assert roster.resolve_author_str("O'Connor", "scotus", "2005-06-20").author_person_id == OCONNOR_ENT
    assert roster.resolve_author_str("O'Connor", "scotus", "2012-06-20").author_resolution_status == "nil"

    # Age-100 cap on open-ended position (George Young born 1916-01-01, NULL term/dod):
    # capped after 2016-12-31 so 2019 visiting Judge Young does NOT false-match.
    assert roster.resolve_author_str("Young", "flmd", "2019-03-29").author_resolution_status == "nil"

    # Post-termination grace window (within 60 days when Tier 1 active == 0):
    # Posner terminated 2017-09-02 -> 2017-09-20 (18 days later) resolves via grace!
    grace = roster.resolve_author_str("Posner", "ca7", "2017-09-20", grace_days=60)
    assert grace.author_resolution_status == "resolved"
    assert grace.author_resolution_method == "roster_unique_post_termination_grace"
    assert grace.author_person_id == POSNER_ENT
    # Outside 60-day grace window -> NIL.
    assert roster.resolve_author_str("Posner", "ca7", "2018-01-15", grace_days=60).author_resolution_status == "nil"

    # Tier 1 active judge ALWAYS wins over dead sibling within grace window:
    # Reynaldo Garza died 2004-09-14; Emilio Garza is active on 2004-10-01 -> resolves to Emilio!
    garza = roster.resolve_author_str("Garza", "ca5", "2004-10-01", grace_days=60)
    assert garza.author_resolution_status == "resolved"
    assert garza.author_resolution_method == "roster_unique_active_bare_surname"
    assert garza.author_person_id == EMILIO_GARZA_ENT

    # Missing date_start & pre-1789 corrupted date_start MUST abstain as NIL.
    assert roster.resolve_author_str("Pulliam", "txwd", "2020-06-01").author_resolution_status == "nil"
    assert roster.resolve_author_str("Allen", "cavc", "2018-06-01").author_resolution_status == "nil"

    # Year-only %Y termination granularity (Heyburn 2015-01-01 %Y -> active through 2015-12-31).
    res_heyburn = roster.resolve_author_str("Heyburn II", "kywd", "2015-04-01")
    assert res_heyburn.author_resolution_status == "resolved"
    assert res_heyburn.author_person_id == HEYBURN_ENT


def test_name_parsing_diacritics_compact_suffix_initials_and_non_person() -> None:
    roster = _sample_roster()

    # Diacritics + compact squashed hyphenated surname.
    res_delg = roster.resolve_author_str("Delgadohernández", "prd", "2016-05-01")
    assert res_delg.author_resolution_status == "resolved"
    assert res_delg.author_resolution_method == "roster_unique_active_compact"
    assert res_delg.author_person_id == DELGADO_ENT

    # Titled SCOTUS author_str.
    res_taney = roster.resolve_author_str("Chief-Justice TANEY", "scotus", "1845-01-01")
    assert res_taney.author_resolution_status == "resolved"
    assert res_taney.author_person_id == TANEY_ENT

    # O'Connor vs O. Hand vs D. Brooks Smith initial parsing!
    p_oc = parse_author_str("O'Connor")
    assert p_oc.surname_spaced == "oconnor"
    assert p_oc.first is None

    p_oh = parse_author_str("O. Hand")
    assert p_oh.first == "o"
    assert p_oh.surname_spaced == "hand"

    p_dbs = parse_author_str("D. Brooks Smith")
    assert p_dbs.first == "d"
    assert p_dbs.middle == "brooks"
    assert p_dbs.surname_spaced == "smith"

    # Disambiguate two active Smiths on pawd via initial/middle, suffix, or magistrate title!
    assert roster.resolve_author_str("Smith", "pawd", "1998-06-01").author_resolution_status == "ambiguous"
    assert roster.resolve_author_str("D. Brooks Smith", "pawd", "1998-06-01").author_person_id == SMITH_SR_ENT
    assert roster.resolve_author_str("Smith Jr.", "pawd", "1998-06-01").author_person_id == SMITH_JR_ENT
    assert roster.resolve_author_str("Magistrate Judge Smith", "pawd", "1998-06-01").author_person_id == SMITH_JR_ENT
    # Conflicting suffix on Heyburn II -> NIL!
    assert roster.resolve_author_str("Heyburn Sr.", "kywd", "2005-01-01").author_resolution_status == "nil"

    # Non-person & OCR-accented institutional author_str values -> NIL.
    for junk in ("By the Board", "Cüriam", "Curiám", "Coürt", "The-Court", "Chief-Justice", "Opinion"):
        res = roster.resolve_author_str(junk, "scotus", "1990-01-01")
        assert res.author_resolution_status == "nil"
        assert res.author_resolution_method == "non_person_author_str"


def test_federal_only_pipeline_zero_state_opinions_and_no_appointer_read(tmp_path: Path) -> None:
    # Build Parquet fixtures deliberately OMITTING appointer_id from court_people_positions
    # and mixing federal (True), state (False), and unscoped (None) opinion clusters!
    people_pq = tmp_path / "court_people.parquet"
    pos_pq = tmp_path / "court_people_positions.parquet"
    ent_pq = tmp_path / "entity_identifiers.parquet"
    clusters_pq = tmp_path / "court_opinion_clusters.parquet"
    opinions_pq = tmp_path / "court_opinions.parquet"
    out_pq = tmp_path / "out_authors.parquet"

    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "1352",
                    "name_first": "Learned",
                    "name_middle": "",
                    "name_last": "Hand",
                    "name_suffix": "",
                    "date_dob": "1872-01-27",
                    "date_dod": "1961-08-18",
                    "is_alias_of_id": None,
                },
                {
                    "person_id": "1351",
                    "name_first": "Augustus",
                    "name_middle": "Noble",
                    "name_last": "Hand",
                    "name_suffix": "",
                    "date_dob": "1869-07-26",
                    "date_dod": "1954-10-28",
                    "is_alias_of_id": None,
                },
                {
                    "person_id": "2606",
                    "name_first": "Richard",
                    "name_middle": "Allen",
                    "name_last": "Posner",
                    "name_suffix": "",
                    "date_dob": "1939-01-01",
                    "date_dod": None,
                    "is_alias_of_id": None,
                },
                # State judge who MUST NEVER be processed.
                {
                    "person_id": "8888",
                    "name_first": "Benjamin",
                    "name_middle": "",
                    "name_last": "Cardozo",
                    "name_suffix": "",
                    "date_dob": "1870-05-24",
                    "date_dod": "1938-07-09",
                    "is_alias_of_id": None,
                },
            ]
        ),
        people_pq,
    )

    # Deliberately NO appointer_id column present!
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "1352",
                    "court_id": "ca2",
                    "position_type": "jud",
                    "date_start": "1924-12-20",
                    "date_granularity_start": "%Y-%m-%d",
                    "date_termination": "1961-08-18",
                    "date_granularity_termination": "%Y-%m-%d",
                    "date_retirement": "1951-06-01",
                },
                {
                    "person_id": "1351",
                    "court_id": "ca2",
                    "position_type": "jud",
                    "date_start": "1928-01-18",
                    "date_granularity_start": "%Y-%m-%d",
                    "date_termination": "1954-10-28",
                    "date_granularity_termination": "%Y-%m-%d",
                    "date_retirement": "1953-06-30",
                },
                {
                    "person_id": "2606",
                    "court_id": "ca7",
                    "position_type": "jud",
                    "date_start": "1981-12-01",
                    "date_granularity_start": "%Y-%m-%d",
                    "date_termination": None,
                    "date_granularity_termination": "",
                    "date_retirement": None,
                },
                {
                    "person_id": "8888",
                    "court_id": "ny",
                    "position_type": "jud",
                    "date_start": "1914-01-01",
                    "date_granularity_start": "%Y-%m-%d",
                    "date_termination": "1932-03-01",
                    "date_granularity_termination": "%Y-%m-%d",
                    "date_retirement": None,
                },
            ]
        ),
        pos_pq,
    )

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"source_system": "courtlistener_person", "source_identifier": "1352", "person_id": LEARNED_HAND_ENT},
                {"source_system": "courtlistener_person", "source_identifier": "1351", "person_id": AUGUSTUS_HAND_ENT},
                {"source_system": "courtlistener_person", "source_identifier": "2606", "person_id": POSNER_ENT},
            ]
        ),
        ent_pq,
    )

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"cluster_id": "c_fed_1", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-10"},
                {"cluster_id": "c_fed_2", "court_id": "ca2", "court_is_federal": True, "date_filed": "1940-06-10"},
                {"cluster_id": "c_fed_3", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-11"},
                {"cluster_id": "c_fed_4", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-12"},
                {"cluster_id": "c_state", "court_id": "ny", "court_is_federal": False, "date_filed": "1928-05-29"},
                {"cluster_id": "c_null", "court_id": "ny", "court_is_federal": None, "date_filed": "1928-05-29"},
            ]
        ),
        clusters_pq,
    )

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"opinion_id": "op_1", "cluster_id": "c_fed_1", "author_id": None, "author_str": "Posner", "per_curiam": False},
                {"opinion_id": "op_2", "cluster_id": "c_fed_2", "author_id": None, "author_str": "Hand", "per_curiam": False},
                {"opinion_id": "op_3", "cluster_id": "c_fed_3", "author_id": "2606", "author_str": "", "per_curiam": False},
                {"opinion_id": "op_4", "cluster_id": "c_fed_4", "author_id": None, "author_str": "Posner", "per_curiam": True},
                {"opinion_id": "op_state_1", "cluster_id": "c_state", "author_id": None, "author_str": "Cardozo", "per_curiam": False},
                {"opinion_id": "op_state_2", "cluster_id": "c_null", "author_id": None, "author_str": "Cardozo", "per_curiam": False},
            ]
        ),
        opinions_pq,
    )

    summary = resolve_federal_opinion_authors(
        opinions_path=opinions_pq,
        clusters_path=clusters_pq,
        court_people_path=people_pq,
        court_positions_path=pos_pq,
        entity_identifiers_path=ent_pq,
        output_parquet=out_pq,
    )

    assert summary.total_federal_opinions == 4
    assert summary.total_non_federal_opinions_processed == 0
    assert summary.structured_in_spicyentities == 1
    assert summary.resolved_in_spicyentities == 1
    assert summary.ambiguous_total == 1
    assert summary.per_curiam_no_author_id == 1

    out_table = pq.read_table(out_pq)
    assert out_table.schema.names == ATTRIBUTION_SCHEMA.names
    rows_by_id = {row["opinion_id"]: row for row in out_table.to_pylist()}
    assert set(rows_by_id) == {"op_1", "op_2", "op_3", "op_4"}
    assert "op_state_1" not in rows_by_id
    assert "op_state_2" not in rows_by_id

    # Raw author_id and author_str are never overwritten.
    assert rows_by_id["op_1"]["author_str_raw"] == "Posner"
    assert rows_by_id["op_1"]["author_id_raw"] is None
    assert rows_by_id["op_1"]["author_person_id"] == POSNER_ENT
    assert rows_by_id["op_1"]["author_resolution_status"] == "resolved"

    assert rows_by_id["op_2"]["author_str_raw"] == "Hand"
    assert rows_by_id["op_2"]["author_person_id"] is None
    assert rows_by_id["op_2"]["author_resolution_status"] == "ambiguous"
    assert rows_by_id["op_2"]["author_candidate_count"] == 2

    assert rows_by_id["op_3"]["author_id_raw"] == "2606"
    assert rows_by_id["op_3"]["author_person_id"] == POSNER_ENT
    assert rows_by_id["op_3"]["author_resolution_status"] == "structured"

    assert rows_by_id["op_4"]["author_str_raw"] == "Posner"
    assert rows_by_id["op_4"]["author_person_id"] is None
    assert rows_by_id["op_4"]["author_resolution_status"] == "nil"
    assert rows_by_id["op_4"]["author_resolution_method"] == "per_curiam"


def test_prose_mention_separation_offsets_unicode_and_digest_guard() -> None:
    roster = _sample_roster()

    # Verify strict schema separation between structured attribution and prose mention fields.
    assert set(PROSE_MENTION_SCHEMA.names).isdisjoint(set(ATTRIBUTION_SCHEMA.names))
    assert "author_person_id" not in PROSE_MENTION_SCHEMA.names

    body = (
        "In dissent, Judge Hand argued against the rule, while Judge Learned Hand's "
        "earlier opinion cited Augustus Noble Hand and Judge VisitingUnknown. "
        "Separately, Hand held a white card."
    )
    digest = sha256_text(body)
    assert digest is not None and len(digest) == 64

    # SHA-256 guard accepts matching hex OR sha256:-prefixed digest, and rejects drift!
    res = extract_opinion_person_mentions(
        body,
        roster,
        source_digest=f"sha256:{digest}",
        court_id="ca2",
        date_filed="1940-06-10",
    )
    assert set(res) == {"mentioned_person", "person_occurrences", "source_digest"}
    assert "author_person_id" not in res
    assert res["source_digest"] == digest
    assert res["mentioned_person"] == sorted([LEARNED_HAND_ENT, AUGUSTUS_HAND_ENT])

    spans = json.loads(res["person_occurrences"])
    # Check every span satisfies [start, end, entity_id, surface, status, margin] and exact offset invariant!
    assert len(spans) == 4
    by_surface = {}
    for start, end, eid, surface, status, margin in spans:
        assert body[start:end] == surface
        assert isinstance(margin, float)
        by_surface[surface] = (eid, status, margin)

    assert by_surface["Judge Hand"] == (None, "AMBIGUOUS", 0.0)
    assert by_surface["Judge Learned Hand"] == (LEARNED_HAND_ENT, "MATCHED", 1.0)
    assert by_surface["Augustus Noble Hand"] == (AUGUSTUS_HAND_ENT, "MATCHED", 1.0)
    assert by_surface["Judge VisitingUnknown"] == (None, "NIL", 0.0)
    # Bare untitled "Hand" in "Hand held a white card" MUST NOT be scanned in prose!
    assert "Hand" not in by_surface

    # Unicode diacritic name in prose ("Judge Gelpí").
    pr_body = "The order of Judge Gelpí was affirmed on appeal."
    pr_res = extract_opinion_person_mentions(
        pr_body,
        roster,
        source_digest=sha256_text(pr_body),
        court_id="prd",
        date_filed="2015-06-01",
    )
    assert pr_res["mentioned_person"] == [GELPI_ENT]
    pr_spans = json.loads(pr_res["person_occurrences"])
    assert len(pr_spans) == 1
    s, e, eid, surf, status, _ = pr_spans[0]
    assert pr_body[s:e] == surf == "Judge Gelpí"
    assert eid == GELPI_ENT and status == "MATCHED"

    # Mismatched source_digest MUST fail closed with ValueError.
    with pytest.raises(ValueError, match="source_digest mismatch"):
        extract_opinion_person_mentions(
            body,
            roster,
            source_digest="0" * 64,
            court_id="ca2",
            date_filed="1940-06-10",
        )


def test_prose_mention_duck_typed_person_mention_index_interop() -> None:
    @dataclass
    class _FakeMatch:
        start: int
        end: int
        status: str
        entity_id: str | None
        margin: float

    class _FakeIndex:
        def scan(self, text: str, *, as_of: Any = None) -> list[_FakeMatch]:
            assert as_of == "2005-01-01"
            idx = text.index("Richard Posner")
            return [_FakeMatch(idx, idx + len("Richard Posner"), "MATCHED", POSNER_ENT, 0.85)]

    text = "Judge Richard Posner wrote the opinion."
    out = extract_opinion_person_mentions(
        text,
        _FakeIndex(),
        source_digest=sha256_text(text),
        date_filed="2005-01-01",
    )
    assert out["mentioned_person"] == [POSNER_ENT]
    spans = json.loads(out["person_occurrences"])
    assert spans == [[6, 20, POSNER_ENT, "Richard Posner", "MATCHED", 0.85]]


def test_live_roster_verification_against_pinned_data_spicygov_ai() -> None:
    """Live integration check against pinned CourtListener + seed-v32 SpicyEntities Parquets."""
    try:
        roster = FederalJudgeRoster.from_parquet(
            court_people_path=PINNED_COURT_PEOPLE_URL,
            court_positions_path=PINNED_COURT_PEOPLE_POSITIONS_URL,
            entity_identifiers_path=PINNED_ENTITY_IDENTIFIERS_URL,
        )
    except (duckdb.IOException, OSError) as exc:
        pytest.skip(f"Live data.spicygov.ai unreachable in offline environment: {exc}")

    # Live seed-v32 has exactly 5,265 courtlistener_person judge mappings.
    assert roster.entity_mapping_count == 5265
    assert roster.tenure_count > 15_000

    # Live ca2 1940 Learned + Augustus Hand MUST abstain as AMBIGUOUS!
    hand_1940 = roster.resolve_author_str("Hand", "ca2", "1940-06-10")
    assert hand_1940.author_resolution_status == "ambiguous"
    assert hand_1940.author_candidate_count == 2
    assert hand_1940.author_person_id is None

    # Live ca2 1955 Hand (after Augustus died 1954-10-28) uniquely resolves to Learned Hand (1352)!
    hand_1955 = roster.resolve_author_str("Hand", "ca2", "1955-06-24")
    assert hand_1955.author_resolution_status == "resolved"
    assert hand_1955.author_courtlistener_person_id == "1352"
    assert hand_1955.author_person_id is not None

    # Live ca7 Posner resolves to Richard Posner (2606), and visiting Posner on ca2 abstains NIL!
    posner_ca7 = roster.resolve_author_str("Posner", "ca7", "1989-02-24")
    assert posner_ca7.author_resolution_status == "resolved"
    assert posner_ca7.author_courtlistener_person_id == "2606"
    assert posner_ca7.author_person_id is not None

    posner_visiting = roster.resolve_author_str("Posner", "ca2", "1989-02-24")
    assert posner_visiting.author_resolution_status == "nil"

    # Live txed "Justice" resolves to William Wayne Justice (1689), while cit "Judge" is NIL!
    ww_justice = roster.resolve_author_str("Justice", "txed", "1980-06-01")
    assert ww_justice.author_resolution_status == "resolved"
    assert ww_justice.author_courtlistener_person_id == "1689"
    assert ww_justice.author_person_id is not None
    assert roster.resolve_author_str("Judge", "cit", "1988-01-12").author_resolution_status == "nil"
