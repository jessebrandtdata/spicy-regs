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
    PINNED_COURT_COURTS_URL,
    PINNED_COURT_PEOPLE_POSITIONS_URL,
    PINNED_COURT_PEOPLE_URL,
    PINNED_ENTITY_IDENTIFIERS_URL,
    PROSE_MENTION_SCHEMA,
    FederalJudgeRoster,
    extract_opinion_person_mentions,
    parse_author_str,
    parse_birth_date,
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
SCALIA_ENT = "person:eeeeeeeeeeeeeeee"
ADAMS_ENT = "person:1212121212121212"
KOLLAR_KOTELLY_ENT = "person:1313131313131313"
PEREZ_GIMENEZ_ENT = "person:1414141414141414"
CAMPBELL_SMITH_ENT = "person:1515151515151515"
CHOE_GROVES_ENT = "person:1616161616161616"
S_KAUFMAN_ENT = "person:1717171717171717"
I_KAUFMAN_ENT = "person:1818181818181818"
MARSHALL_ENT = "person:1919191919191919"
STEWART_ENT = "person:1a1a1a1a1a1a1a1a"
LAVENSKI_SMITH_ENT = "person:1b1b1b1b1b1b1b1b"
HINDERAKER_ENT = "person:1c1c1c1c1c1c1c1c"
ALLEN_ENT = "person:1d1d1d1d1d1d1d1d"
JOHN_JAY_ENT = "person:1e1e1e1e1e1e1e1e"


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
        # Alias cycle (88801 -> 88802 -> 88801) for cycle-guard verification.
        {
            "person_id": "88801",
            "name_first": "Cycle",
            "name_middle": "",
            "name_last": "One",
            "name_suffix": "",
            "date_dob": None,
            "date_dod": None,
            "is_alias_of_id": "88802",
        },
        {
            "person_id": "88802",
            "name_first": "Cycle",
            "name_middle": "",
            "name_last": "Two",
            "name_suffix": "",
            "date_dob": None,
            "date_dod": None,
            "is_alias_of_id": "88801",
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
        {
            "person_id": "2852",
            "name_first": "Antonin",
            "name_middle": "",
            "name_last": "Scalia",
            "name_suffix": "",
            "date_dob": "1936-03-11",
            "date_dod": "2016-02-13",
            "is_alias_of_id": None,
        },
        {
            "person_id": "1001",
            "name_first": "Arlin",
            "name_middle": "M.",
            "name_last": "Adams",
            "name_suffix": "",
            "date_dob": "1921-04-16",
            "date_dod": "2015-12-22",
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
        # Pre-1789 birth date Founding Era SCOTUS justice (open-ended zombie cap test).
        {
            "person_id": "1616",
            "name_first": "John",
            "name_middle": "",
            "name_last": "Jay",
            "name_suffix": "",
            "date_dob": "1745-12-12",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Compound surname + diacritic tests.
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
        {
            "person_id": "1810",
            "name_first": "Colleen",
            "name_middle": "",
            "name_last": "Kollar-Kotelly",
            "name_suffix": "",
            "date_dob": "1943-04-17",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        {
            "person_id": "2532",
            "name_first": "Juan",
            "name_middle": "Manuel",
            "name_last": "Perez-Gimenez",
            "name_suffix": "",
            "date_dob": "1941-03-28",
            "date_dod": "2020-12-10",
            "is_alias_of_id": None,
        },
        {
            "person_id": "10142",
            "name_first": "Patricia",
            "name_middle": "E",
            "name_last": "Campbell-Smith",
            "name_suffix": "",
            "date_dob": "1966-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        {
            "person_id": "8557",
            "name_first": "Jennifer",
            "name_middle": "Choe",
            "name_last": "Groves",
            "name_suffix": "",
            "date_dob": "1969-01-01",
            "date_dod": None,
            "is_alias_of_id": None,
        },
        # Numeric CourtListener suffix '2' -> 'ii' + min(termination, dod) guard.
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
        # Recess appointment tests: Kaufmans (nysd), Thurgood Marshall (ca2), Potter Stewart (scotus).
        {
            "person_id": "1712",
            "name_first": "Samuel",
            "name_middle": "Hamilton",
            "name_last": "Kaufman",
            "name_suffix": "",
            "date_dob": "1893-10-26",
            "date_dod": "1960-05-05",
            "is_alias_of_id": None,
        },
        {
            "person_id": "1711",
            "name_first": "Irving",
            "name_middle": "Robert",
            "name_last": "Kaufman",
            "name_suffix": "",
            "date_dob": "1910-06-24",
            "date_dod": "1992-02-01",
            "is_alias_of_id": None,
        },
        {
            "person_id": "2054",
            "name_first": "Thurgood",
            "name_middle": "",
            "name_last": "Marshall",
            "name_suffix": "",
            "date_dob": "1908-07-02",
            "date_dod": "1993-01-24",
            "is_alias_of_id": None,
        },
        {
            "person_id": "3109",
            "name_first": "Potter",
            "name_middle": "",
            "name_last": "Stewart",
            "name_suffix": "",
            "date_dob": "1915-01-23",
            "date_dod": "1985-12-07",
            "is_alias_of_id": None,
        },
        # Lavenski R. Smith on ca8 (for "Smith, C." regression test).
        {
            "person_id": "3014",
            "name_first": "Lavenski",
            "name_middle": "R.",
            "name_last": "Smith",
            "name_suffix": "",
            "date_dob": "1958-10-31",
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
        # Truly undated judge (no start, no recess, no confirmation -> excluded).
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
        # date_confirmation fallback: NULL date_start (Hinderaker) and corrupted 0217-08-11 (Allen).
        {
            "person_id": "15399",
            "name_first": "John",
            "name_middle": "",
            "name_last": "Hinderaker",
            "name_suffix": "",
            "date_dob": "1968-01-01",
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
        # Chief Justice Taney (scotus titled query, pre-1789 birth date 1777).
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
            "date_recess_appointment": None,
            "date_confirmation": "1924-12-20",
            "date_termination": "1961-08-18",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "1951-06-01",
        },
        # Augustus Noble Hand: recess 1927-05-19, formal start 1928-01-18, died 1954-10-28.
        {
            "person_id": "1351",
            "court_id": "ca2",
            "position_type": "jud",
            "date_start": "1928-01-18",
            "date_granularity_start": "%Y-%m-%d",
            "date_recess_appointment": "1927-05-19",
            "date_confirmation": "1928-01-18",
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
        # Antonin Scalia on scotus (1986..2016-02-13).
        {
            "person_id": "2852",
            "court_id": "scotus",
            "position_type": "jud",
            "date_start": "1986-09-25",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2016-02-13",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        # Arlin Adams on ca3 (for trailing apostrophe prose test: "Judge Adams' opinion").
        {
            "person_id": "1001",
            "court_id": "ca3",
            "position_type": "jud",
            "date_start": "1969-10-02",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "1987-01-02",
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
        # Open-ended Founding Era SCOTUS justice born 1745 (tests pre-1789 dob + uniform dob+100 cap).
        {
            "person_id": "1616",
            "court_id": "scotus",
            "position_type": "jud",
            "date_start": "1789-09-26",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        # Compound & hyphenated surname federal judges.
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
        {
            "person_id": "1810",
            "court_id": "dcd",
            "position_type": "jud",
            "date_start": "1997-03-26",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        {
            "person_id": "2532",
            "court_id": "prd",
            "position_type": "jud",
            "date_start": "1979-12-06",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": "2020-12-10",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "2006-03-28",
        },
        {
            "person_id": "10142",
            "court_id": "uscfc",
            "position_type": "jud",
            "date_start": "2013-09-19",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        {
            "person_id": "8557",
            "court_id": "cit",
            "position_type": "jud",
            "date_start": "2016-06-08",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        # John Heyburn II: year-only termination 2015-01-01 (%Y -> 2015-12-31) capped by dod 2015-04-29!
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
        # Recess appointment positions: Kaufmans (nysd), Marshall (ca2), Stewart (scotus).
        {
            "person_id": "1712",
            "court_id": "nysd",
            "position_type": "jud",
            "date_start": "1949-02-02",
            "date_granularity_start": "%Y-%m-%d",
            "date_recess_appointment": "1948-06-22",
            "date_termination": "1960-05-05",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        {
            "person_id": "1711",
            "court_id": "nysd",
            "position_type": "jud",
            "date_start": "1950-04-07",
            "date_granularity_start": "%Y-%m-%d",
            "date_recess_appointment": "1949-10-21",
            "date_termination": "1961-09-22",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        {
            "person_id": "2054",
            "court_id": "ca2",
            "position_type": "jud",
            "date_start": "1962-09-14",
            "date_granularity_start": "%Y-%m-%d",
            "date_recess_appointment": "1961-10-05",
            "date_termination": "1965-08-23",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": None,
        },
        {
            "person_id": "3109",
            "court_id": "scotus",
            "position_type": "jud",
            "date_start": "1959-05-07",
            "date_granularity_start": "%Y-%m-%d",
            "date_recess_appointment": "1958-10-14",
            "date_termination": "1985-12-07",
            "date_granularity_termination": "%Y-%m-%d",
            "date_retirement": "1981-07-03",
        },
        # Lavenski R. Smith on ca8.
        {
            "person_id": "3014",
            "court_id": "ca8",
            "position_type": "jud",
            "date_start": "2002-07-19",
            "date_granularity_start": "%Y-%m-%d",
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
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
        # Truly undated (NULL start, recess, confirmation -> excluded).
        {
            "person_id": "14438",
            "court_id": "txwd",
            "position_type": "jud",
            "date_start": None,
            "date_granularity_start": "",
            "date_recess_appointment": None,
            "date_confirmation": None,
            "date_termination": None,
            "date_granularity_termination": "",
            "date_retirement": None,
        },
        # date_confirmation fallback: NULL date_start (Hinderaker) and corrupted 0217-08-11 (Allen).
        {
            "person_id": "15399",
            "court_id": "azd",
            "position_type": "jud",
            "date_start": None,
            "date_granularity_start": "",
            "date_recess_appointment": None,
            "date_confirmation": "2020-09-23",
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
            "date_recess_appointment": None,
            "date_confirmation": "2017-08-03",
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
        {"source_system": "courtlistener_person", "source_identifier": "2852", "person_id": SCALIA_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1001", "person_id": ADAMS_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "2449", "person_id": OCONNOR_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1616", "person_id": JOHN_JAY_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "851", "person_id": DELGADO_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1177", "person_id": GELPI_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1810", "person_id": KOLLAR_KOTELLY_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "2532", "person_id": PEREZ_GIMENEZ_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "10142", "person_id": CAMPBELL_SMITH_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "8557", "person_id": CHOE_GROVES_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1442", "person_id": HEYBURN_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1689", "person_id": JUSTICE_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1163", "person_id": REYN_GARZA_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1162", "person_id": EMILIO_GARZA_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1712", "person_id": S_KAUFMAN_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "1711", "person_id": I_KAUFMAN_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "2054", "person_id": MARSHALL_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "3109", "person_id": STEWART_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "3014", "person_id": LAVENSKI_SMITH_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "15399", "person_id": HINDERAKER_ENT},
        {"source_system": "courtlistener_person", "source_identifier": "14454", "person_id": ALLEN_ENT},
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


def test_ca2_learned_and_augustus_hand_ambiguity_and_recess_appointments() -> None:
    roster = _sample_roster()

    # P0-1: 1927-07-01 (during Augustus Noble Hand's recess appointment 1927-05-19) -> AMBIGUOUS!
    amb_1927 = roster.resolve_author_str("Hand", "ca2", "1927-07-01")
    assert amb_1927.author_resolution_status == "ambiguous"
    assert amb_1927.author_candidate_count == 2
    assert amb_1927.author_person_id is None

    # 1940: BOTH Learned Hand (1924..1961) and Augustus Noble Hand (1927..1954) active on ca2 -> AMBIGUOUS!
    amb_1940 = roster.resolve_author_str("Hand", "ca2", "1940-06-10")
    assert amb_1940.author_resolution_status == "ambiguous"
    assert amb_1940.author_resolution_method == "roster_ambiguous_active"
    assert amb_1940.author_candidate_count == 2
    assert amb_1940.author_person_id is None
    assert amb_1940.author_courtlistener_person_id is None

    # P0-1: nysd Kaufman on 1949-12-01 (Irving Kaufman recess 1949-10-21 + Samuel Kaufman) -> AMBIGUOUS!
    amb_kaufman = roster.resolve_author_str("Kaufman", "nysd", "1949-12-01")
    assert amb_kaufman.author_resolution_status == "ambiguous"
    assert amb_kaufman.author_candidate_count == 2

    # P0-1: Recess-appointed Thurgood Marshall (ca2) & Potter Stewart (scotus) resolve cleanly!
    res_marshall = roster.resolve_author_str("Marshall", "ca2", "1962-03-01")
    assert res_marshall.author_resolution_status == "resolved"
    assert res_marshall.author_person_id == MARSHALL_ENT
    assert res_marshall.author_courtlistener_person_id == "2054"

    res_stewart = roster.resolve_author_str("Stewart", "scotus", "1959-01-15")
    assert res_stewart.author_resolution_status == "resolved"
    assert res_stewart.author_person_id == STEWART_ENT
    assert res_stewart.author_courtlistener_person_id == "3109"

    # Initial / full / comma-inverted queries cleanly disambiguate even during overlap!
    res_l = roster.resolve_author_str("L. Hand", "ca2", "1940-06-10")
    assert res_l.author_resolution_status == "resolved"
    assert res_l.author_person_id == LEARNED_HAND_ENT

    res_a = roster.resolve_author_str("Hand, Augustus N.", "ca2", "1940-06-10")
    assert res_a.author_resolution_status == "resolved"
    assert res_a.author_person_id == AUGUSTUS_HAND_ENT

    # 1926 (before Augustus recess 1927-05-19): uniquely Learned Hand (alias 99999 excluded!).
    res_1926 = roster.resolve_author_str("Hand", "ca2", "1926-06-01")
    assert res_1926.author_resolution_status == "resolved"
    assert res_1926.author_person_id == LEARNED_HAND_ENT

    # 1955 (after Augustus died 1954-10-28; Learned Senior Judge until 1961): uniquely Learned Hand!
    res_1955 = roster.resolve_author_str("Hand", "ca2", "1955-06-24")
    assert res_1955.author_resolution_status == "resolved"
    assert res_1955.author_person_id == LEARNED_HAND_ENT


def test_p0_2_bare_c_initial_never_stripped_while_cj_title_works() -> None:
    roster = _sample_roster()

    # P0-2: "Smith, C." MUST preserve first='c' and MUST NOT resolve to Lavenski R. Smith!
    p_sc = parse_author_str("Smith, C.")
    assert p_sc.surname_spaced == "smith"
    assert p_sc.first == "c"
    assert p_sc.middle is None
    assert p_sc.kind == "initial_surname"
    res_sc = roster.resolve_author_str("Smith, C.", "ca8", "2004-03-11")
    assert res_sc.author_resolution_status == "nil"
    assert res_sc.author_person_id is None

    # P0-2: "Smith, John C." MUST preserve middle='c'!
    p_sjc = parse_author_str("Smith, John C.")
    assert p_sjc.surname_spaced == "smith"
    assert p_sjc.first == "john"
    assert p_sjc.middle == "c"
    assert p_sjc.kind == "full_name"

    # Explicit "C.J." / "C. J." / "C J" judicial titles still strip cleanly!
    for form in ("Warren, C.J.", "Warren, C. J.", "Warren, C J", "Warren C.J."):
        pw = parse_author_str(form)
        assert pw.surname_spaced == "warren"
        assert pw.first is None
        assert pw.title_role == "judge"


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


def test_per_curiam_structured_author_id_and_alias_cycle_guard() -> None:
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

    # P2: Alias cycle fails closed instead of looping infinitely.
    cyc = roster.resolve_structured_author("88801")
    assert cyc.author_resolution_status == "nil"
    assert cyc.author_resolution_method == "alias_cycle_author_id"
    assert cyc.author_person_id is None


def test_p1_1_hyphenated_compound_surnames_and_middle_name_fallback() -> None:
    roster = _sample_roster()

    # Hyphenated surnames MUST match directly as compound surnames!
    res_kk = roster.resolve_author_str("Kollar-Kotelly", "dcd", "2008-05-01")
    assert res_kk.author_resolution_status == "resolved"
    assert res_kk.author_person_id == KOLLAR_KOTELLY_ENT

    res_kk_full = roster.resolve_author_str("Colleen Kollar-Kotelly", "dcd", "2008-05-01")
    assert res_kk_full.author_resolution_status == "resolved"
    assert res_kk_full.author_person_id == KOLLAR_KOTELLY_ENT

    # Conflicting first name with hyphenated surname MUST still abstain as NIL!
    assert roster.resolve_author_str("Robert Kollar-Kotelly", "dcd", "2008-05-01").author_resolution_status == "nil"

    res_pg = roster.resolve_author_str("Perez-Gimenez", "prd", "2010-05-01")
    assert res_pg.author_resolution_status == "resolved"
    assert res_pg.author_person_id == PEREZ_GIMENEZ_ENT

    res_cs = roster.resolve_author_str("Campbell-Smith", "uscfc", "2016-05-01")
    assert res_cs.author_resolution_status == "resolved"
    assert res_cs.author_person_id == CAMPBELL_SMITH_ENT

    # Diacritic hyphenated & squashed forms of space-separated surname ("Delgado Hernandez").
    for form in ("Delgado-Hernández", "Delgadohernández", "Delgado Hernandez"):
        res_dh = roster.resolve_author_str(form, "prd", "2016-05-01")
        assert res_dh.author_resolution_status == "resolved"
        assert res_dh.author_person_id == DELGADO_ENT

    # Fallback preserved for judges whose hyphenated first half sits in name_middle ("Choe-Groves")!
    res_cg = roster.resolve_author_str("Choe-Groves", "cit", "2018-09-14")
    assert res_cg.author_resolution_status == "resolved"
    assert res_cg.author_person_id == CHOE_GROVES_ENT


def test_p1_3_tenure_edge_cases_birth_year_confirmation_dod_and_grace() -> None:
    roster = _sample_roster()

    # Pre-1789 birth date parsing works (Founding Era judges).
    assert parse_birth_date("1745-12-12") is not None
    # Uniform dob+100 cap applies on scotus too: open-ended John Jay (b. 1745) capped at 1845-12-31!
    assert roster.resolve_author_str("Jay", "scotus", "1793-02-18").author_person_id == JOHN_JAY_ENT
    assert roster.resolve_author_str("Jay", "scotus", "1900-01-01").author_resolution_status == "nil"

    # min(date_termination, date_dod): Heyburn %Y termination (2015-12-31) is capped by dod (2015-04-29)!
    assert roster.resolve_author_str("Heyburn II", "kywd", "2015-04-01").author_person_id == HEYBURN_ENT
    assert roster.resolve_author_str("Heyburn II", "kywd", "2015-11-15").author_resolution_status == "nil"

    # date_confirmation fallback: NULL date_start (Hinderaker) and corrupted 0217-08-11 (Allen)!
    assert roster.resolve_author_str("Hinderaker", "azd", "2021-06-01").author_person_id == HINDERAKER_ENT
    assert roster.resolve_author_str("Hinderaker", "azd", "2019-06-01").author_resolution_status == "nil"
    assert roster.resolve_author_str("Allen", "cavc", "2018-06-01").author_person_id == ALLEN_ENT
    assert roster.resolve_author_str("Allen", "cavc", "2015-06-01").author_resolution_status == "nil"

    # Truly undated position (no start, no recess, no confirmation) stays NIL.
    assert roster.resolve_author_str("Pulliam", "txwd", "2020-06-01").author_resolution_status == "nil"

    # Senior Article III judge with real surname "Justice" stays active through senior status.
    assert roster.resolve_author_str("Justice", "txed", "2003-04-10").author_person_id == JUSTICE_ENT
    assert roster.resolve_author_str("Judge", "cit", "1988-01-12").author_resolution_status == "nil"

    # Retired SCOTUS Justice (O'Connor retired 2006-01-31): matches before, NIL years after.
    assert roster.resolve_author_str("O'Connor", "scotus", "2005-06-20").author_person_id == OCONNOR_ENT
    assert roster.resolve_author_str("O'Connor", "scotus", "2012-06-20").author_resolution_status == "nil"

    # Age-100 cap on open-ended district position (George Young born 1916): NIL in 2019.
    assert roster.resolve_author_str("Young", "flmd", "2019-03-29").author_resolution_status == "nil"

    # Post-termination grace window (within 60d when Tier 1 == 0): Posner terminated 2017-09-02.
    grace = roster.resolve_author_str("Posner", "ca7", "2017-09-20", grace_days=60)
    assert grace.author_resolution_status == "resolved"
    assert grace.author_resolution_method == "roster_unique_post_termination_grace"
    assert grace.author_person_id == POSNER_ENT
    assert roster.resolve_author_str("Posner", "ca7", "2018-01-15", grace_days=60).author_resolution_status == "nil"

    # Tier 1 active judge ALWAYS wins over dead sibling within grace window (Emilio vs Reynaldo Garza).
    garza = roster.resolve_author_str("Garza", "ca5", "2004-10-01", grace_days=60)
    assert garza.author_resolution_status == "resolved"
    assert garza.author_resolution_method == "roster_unique_active_bare_surname"
    assert garza.author_person_id == EMILIO_GARZA_ENT


def test_name_parsing_titled_initials_suffix_and_non_person() -> None:
    roster = _sample_roster()

    assert roster.resolve_author_str("Chief-Justice TANEY", "scotus", "1845-01-01").author_person_id == TANEY_ENT

    # O'Connor vs O. Hand vs D. Brooks Smith initial parsing!
    assert parse_author_str("O'Connor").first is None
    assert parse_author_str("O. Hand").first == "o"
    assert parse_author_str("D. Brooks Smith").first == "d"

    # Disambiguate two active Smiths on pawd via initial/middle, suffix, or magistrate title!
    assert roster.resolve_author_str("Smith", "pawd", "1998-06-01").author_resolution_status == "ambiguous"
    assert roster.resolve_author_str("D. Brooks Smith", "pawd", "1998-06-01").author_person_id == SMITH_SR_ENT
    assert roster.resolve_author_str("Smith Jr.", "pawd", "1998-06-01").author_person_id == SMITH_JR_ENT
    assert roster.resolve_author_str("Magistrate Judge Smith", "pawd", "1998-06-01").author_person_id == SMITH_JR_ENT
    assert roster.resolve_author_str("Heyburn Sr.", "kywd", "2005-01-01").author_resolution_status == "nil"

    # Non-person & OCR-accented institutional author_str values -> NIL.
    for junk in ("By the Board", "Cüriam", "Curiám", "Coürt", "The-Court", "Chief-Justice", "Opinion"):
        res = roster.resolve_author_str(junk, "scotus", "1990-01-01")
        assert res.author_resolution_status == "nil"
        assert res.author_resolution_method == "non_person_author_str"


def test_p0_3_federal_only_roster_zero_state_opinions_and_unknown_author_id_bucketing(tmp_path: Path) -> None:
    # Build Parquet fixtures deliberately OMITTING appointer_id from court_people_positions,
    # mixing federal (F/FD) and state (S) courts in court_courts.parquet, AND including an
    # unknown structured author_id to verify P2 summary bucketing!
    courts_pq = tmp_path / "court_courts.parquet"
    people_pq = tmp_path / "court_people.parquet"
    pos_pq = tmp_path / "court_people_positions.parquet"
    ent_pq = tmp_path / "entity_identifiers.parquet"
    clusters_pq = tmp_path / "court_opinion_clusters.parquet"
    opinions_pq = tmp_path / "court_opinions.parquet"
    out_pq = tmp_path / "out_authors.parquet"

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"court_id": "ca2", "jurisdiction": "F"},
                {"court_id": "ca7", "jurisdiction": "F"},
                {"court_id": "ny", "jurisdiction": "S"},
            ]
        ),
        courts_pq,
    )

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
                # State judge Benjamin Cardozo (ny, jurisdiction='S'): MUST be excluded from FederalJudgeRoster!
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
                    "date_recess_appointment": None,
                    "date_confirmation": "1924-12-20",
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
                    "date_recess_appointment": "1927-05-19",
                    "date_confirmation": "1928-01-18",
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
                    "date_recess_appointment": None,
                    "date_confirmation": "1981-12-01",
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
                    "date_recess_appointment": None,
                    "date_confirmation": None,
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
                {"source_system": "courtlistener_person", "source_identifier": "8888", "person_id": "person:8888888888888889"},
            ]
        ),
        ent_pq,
    )

    # P0-3 check: FederalJudgeRoster.from_parquet strictly drops state court ('ny') positions!
    fed_roster = FederalJudgeRoster.from_parquet(
        court_people_path=people_pq,
        court_positions_path=pos_pq,
        entity_identifiers_path=ent_pq,
        court_courts_path=courts_pq,
    )
    assert fed_roster.tenure_count == 3
    assert fed_roster.active_judges("ny", "1925-06-01") == []
    cardozo_prose = extract_opinion_person_mentions(
        "Judge Benjamin Cardozo wrote the opinion.",
        fed_roster,
        court_id=None,
        date_filed="1925-06-01",
    )
    assert cardozo_prose["mentioned_person"] == []

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"cluster_id": "c_fed_1", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-10"},
                {"cluster_id": "c_fed_2", "court_id": "ca2", "court_is_federal": True, "date_filed": "1927-07-01"},
                {"cluster_id": "c_fed_3", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-11"},
                {"cluster_id": "c_fed_4", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-12"},
                {"cluster_id": "c_fed_5", "court_id": "ca7", "court_is_federal": True, "date_filed": "1995-03-13"},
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
                # Unknown structured author_id -> MUST bucket under unknown_author_id_total, NOT candidate_author_str_total!
                {"opinion_id": "op_5", "cluster_id": "c_fed_5", "author_id": "9999999", "author_str": "", "per_curiam": False},
                {"opinion_id": "op_state_1", "cluster_id": "c_state", "author_id": None, "author_str": "Cardozo", "per_curiam": False},
                {"opinion_id": "op_state_2", "cluster_id": "c_null", "author_id": None, "author_str": "Cardozo", "per_curiam": False},
            ]
        ),
        opinions_pq,
    )

    summary = resolve_federal_opinion_authors(
        opinions_path=opinions_pq,
        clusters_path=clusters_pq,
        court_courts_path=courts_pq,
        court_people_path=people_pq,
        court_positions_path=pos_pq,
        entity_identifiers_path=ent_pq,
        output_parquet=out_pq,
    )

    assert summary.total_federal_opinions == 5
    assert summary.total_non_federal_opinions_processed == 0
    assert summary.structured_in_spicyentities == 1
    assert summary.unknown_author_id_total == 1
    assert summary.candidate_author_str_total == 2  # ONLY op_1 + op_2 (NOT op_5!)
    assert summary.resolved_in_spicyentities == 1
    assert summary.ambiguous_total == 1
    assert summary.per_curiam_no_author_id == 1

    out_table = pq.read_table(out_pq)
    assert out_table.schema.names == ATTRIBUTION_SCHEMA.names
    rows_by_id = {row["opinion_id"]: row for row in out_table.to_pylist()}
    assert set(rows_by_id) == {"op_1", "op_2", "op_3", "op_4", "op_5"}
    assert "op_state_1" not in rows_by_id
    assert "op_state_2" not in rows_by_id
    assert rows_by_id["op_2"]["author_resolution_status"] == "ambiguous"
    assert rows_by_id["op_5"]["author_resolution_method"] == "unknown_author_id"


def test_p1_2_prose_mentions_punctuation_prefix_backoff_causal_bound_and_margin() -> None:
    roster = _sample_roster()

    # Verify strict schema separation between structured attribution and prose mention fields.
    assert set(PROSE_MENTION_SCHEMA.names).isdisjoint(set(ATTRIBUTION_SCHEMA.names))
    assert "author_person_id" not in PROSE_MENTION_SCHEMA.names

    # P1-2(b) + (c): trailing apostrophe, closing quotes, double hyphens, and greedy over-capture!
    tricky = (
        "In Judge Adams' opinion and 'Judge Posner' in Judge Posner--who sat on "
        "Judge Posner Seventh Circuit--the panel followed Justice Scalia Supreme Court "
        "and noted Judge Learned Hand Wrote this rule; Judge VisitingUnknown Wrote otherwise."
    )
    digest = sha256_text(tricky)
    assert digest is not None and len(digest) == 64

    res = extract_opinion_person_mentions(
        tricky,
        roster,
        source_digest=f"sha256:{digest}",
        court_id=None,
        date_filed="2020-06-15",  # P1-2(d): 2020 opinion citing deceased historical judges!
    )
    assert set(res) == {"mentioned_person", "person_occurrences", "source_digest"}
    assert "author_person_id" not in res
    assert res["mentioned_person"] == sorted([ADAMS_ENT, LEARNED_HAND_ENT, POSNER_ENT, SCALIA_ENT])

    spans = json.loads(res["person_occurrences"])
    surfaces = [(surf, eid, status) for _, _, eid, surf, status, _ in spans]
    for start, end, _eid, surface, _status, _margin in spans:
        assert tricky[start:end] == surface
    assert ("Judge Adams", ADAMS_ENT, "MATCHED") in surfaces
    assert ("Judge Posner", POSNER_ENT, "MATCHED") in surfaces
    assert ("Justice Scalia", SCALIA_ENT, "MATCHED") in surfaces
    assert ("Judge Learned Hand", LEARNED_HAND_ENT, "MATCHED") in surfaces
    assert ("Judge VisitingUnknown", None, "NIL") in surfaces
    # Ensure zero trailing punctuation or greedy over-capture leaked into surfaces!
    for _, _, _, surface, _, _ in spans:
        assert not surface.endswith(("'", "-", "Circuit", "Court", "Wrote"))

    # P1-2(d): Causal lower bound rejects citing Learned Hand BEFORE his 1924 appointment!
    pre_1924 = extract_opinion_person_mentions(
        "Judge Learned Hand decided this issue.",
        roster,
        court_id="ca2",
        date_filed="1920-01-01",
    )
    assert pre_1924["mentioned_person"] == []
    assert json.loads(pre_1924["person_occurrences"])[0][4] == "NIL"

    # P2: Built-in prose scanner respects margin_delta!
    strict_margin = extract_opinion_person_mentions(
        "Judge Learned Hand decided this issue.",
        roster,
        court_id="ca2",
        date_filed="2020-01-01",
        margin_delta=1.5,
    )
    assert strict_margin["mentioned_person"] == []
    assert json.loads(strict_margin["person_occurrences"])[0][4] == "AMBIGUOUS"

    # Unicode diacritic name in prose ("Judge Gelpí") & ambiguous "Judge Hand" in 1940 ca2.
    pr_body = "The order of Judge Gelpí cited Judge Hand."
    pr_res = extract_opinion_person_mentions(
        pr_body,
        roster,
        source_digest=sha256_text(pr_body),
        court_id="prd",
        date_filed="2015-06-01",
    )
    assert pr_res["mentioned_person"] == [GELPI_ENT]

    ca2_amb = extract_opinion_person_mentions(
        "In dissent, Judge Hand argued, while Hand held a white card.",
        roster,
        court_id="ca2",
        date_filed="1940-06-10",
    )
    assert ca2_amb["mentioned_person"] == []
    ca2_spans = json.loads(ca2_amb["person_occurrences"])
    assert len(ca2_spans) == 1
    assert ca2_spans[0][3] == "Judge Hand" and ca2_spans[0][4] == "AMBIGUOUS"

    # Mismatched source_digest MUST fail closed with ValueError.
    with pytest.raises(ValueError, match="source_digest mismatch"):
        extract_opinion_person_mentions(
            tricky,
            roster,
            source_digest="0" * 64,
            court_id=None,
            date_filed="2020-06-15",
        )


def test_prose_prefix_never_strips_proper_noun_surname() -> None:
    """Round 2 regression: stop-word-only backtracking must NEVER strip a real surname."""
    thomas_ent = "person:2a2a2a2a2a2a2a2a"
    frank_ent = "person:2b2b2b2b2b2b2b2b"
    roster = FederalJudgeRoster.from_rows(
        people_rows=[
            {
                "person_id": "3200",
                "name_first": "Clarence",
                "name_middle": "",
                "name_last": "Thomas",
                "name_suffix": "",
                "date_dob": "1948-06-23",
                "date_dod": None,
                "is_alias_of_id": None,
            },
            {
                "person_id": "1107",
                "name_first": "Jerome",
                "name_middle": "New",
                "name_last": "Frank",
                "name_suffix": "",
                "date_dob": "1889-09-10",
                "date_dod": "1957-01-13",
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
        ],
        position_rows=[
            {
                "person_id": "3200",
                "court_id": "scotus",
                "position_type": "jud",
                "date_start": "1991-10-18",
                "date_granularity_start": "%Y-%m-%d",
                "date_termination": None,
                "date_granularity_termination": "",
            },
            {
                "person_id": "1107",
                "court_id": "ca2",
                "position_type": "jud",
                "date_start": "1941-03-27",
                "date_granularity_start": "%Y-%m-%d",
                "date_termination": "1957-01-13",
                "date_granularity_termination": "%Y-%m-%d",
            },
            {
                "person_id": "2606",
                "court_id": "ca7",
                "position_type": "jud",
                "date_start": "1981-12-01",
                "date_granularity_start": "%Y-%m-%d",
                "date_termination": "2017-09-02",
                "date_granularity_termination": "%Y-%m-%d",
            },
            {
                "person_id": "1352",
                "court_id": "ca2",
                "position_type": "jud",
                "date_start": "1924-12-20",
                "date_granularity_start": "%Y-%m-%d",
                "date_termination": "1961-08-18",
                "date_granularity_termination": "%Y-%m-%d",
            },
        ],
        entity_identifier_rows=[
            {"source_system": "courtlistener_person", "source_identifier": "3200", "person_id": thomas_ent},
            {"source_system": "courtlistener_person", "source_identifier": "1107", "person_id": frank_ent},
            {"source_system": "courtlistener_person", "source_identifier": "2606", "person_id": POSNER_ENT},
            {"source_system": "courtlistener_person", "source_identifier": "1352", "person_id": LEARNED_HAND_ENT},
        ],
    )

    # MUST abstain as NIL — NEVER strip "Hardiman" to falsely match Clarence Thomas!
    r_hardiman = extract_opinion_person_mentions(
        "Judge Thomas Hardiman wrote the opinion.",
        roster,
        court_id="scotus",
        date_filed="2020-06-01",
    )
    assert r_hardiman["mentioned_person"] == []
    spans_h = json.loads(r_hardiman["person_occurrences"])
    assert len(spans_h) == 1
    assert spans_h[0][3] == "Judge Thomas Hardiman" and spans_h[0][4] == "NIL"

    # MUST abstain as NIL — NEVER strip "Easterbrook" to falsely match Jerome Frank!
    r_easterbrook = extract_opinion_person_mentions(
        "Judge Frank Easterbrook dissented.",
        roster,
        court_id="ca2",
        date_filed="2020-06-01",
    )
    assert r_easterbrook["mentioned_person"] == []
    spans_e = json.loads(r_easterbrook["person_occurrences"])
    assert len(spans_e) == 1
    assert spans_e[0][3] == "Judge Frank Easterbrook" and spans_e[0][4] == "NIL"

    # MUST abstain as NIL — NEVER strip arbitrary proper noun "Nonexistent" to match Posner!
    r_nonexistent = extract_opinion_person_mentions(
        "Judge Posner Nonexistent concurred.",
        roster,
        court_id=None,
        date_filed="2020-06-01",
    )
    assert r_nonexistent["mentioned_person"] == []
    spans_n = json.loads(r_nonexistent["person_occurrences"])
    assert len(spans_n) == 1
    assert spans_n[0][3] == "Judge Posner Nonexistent" and spans_n[0][4] == "NIL"

    # Stop-word-bounded backtracking MUST STILL resolve trailing court/action words!
    r_ok = extract_opinion_person_mentions(
        "Judge Posner Seventh Circuit cited Judge Learned Hand Wrote this rule.",
        roster,
        court_id=None,
        date_filed="2020-06-01",
    )
    assert r_ok["mentioned_person"] == sorted([POSNER_ENT, LEARNED_HAND_ENT])
    spans_ok = json.loads(r_ok["person_occurrences"])
    assert [(s[3], s[2], s[4]) for s in spans_ok] == [
        ("Judge Posner", POSNER_ENT, "MATCHED"),
        ("Judge Learned Hand", LEARNED_HAND_ENT, "MATCHED"),
    ]


def test_p1_2a_prose_mention_duck_typed_scan_interop_and_empty_date_coercion() -> None:
    @dataclass
    class _FakeMatch:
        start: int
        end: int
        status: str
        entity_id: str | None
        margin: float

    seen_as_of: list[Any] = []

    class _FakeIndex:
        def scan(self, text: str, *, as_of: Any = None) -> list[_FakeMatch]:
            seen_as_of.append(as_of)
            p_idx = text.index("Richard Posner")
            b_idx = text.index("Bad Entity")
            return [
                _FakeMatch(p_idx, p_idx + len("Richard Posner"), "MATCHED", POSNER_ENT, 0.85),
                # Non-opaque entity_id MUST be downgraded (never emit MATCHED with entity_id=None!).
                _FakeMatch(b_idx, b_idx + len("Bad Entity"), "MATCHED", "cl:9999", 0.90),
            ]

    text = "Judge Richard Posner cited Bad Entity."
    out = extract_opinion_person_mentions(
        text,
        _FakeIndex(),
        source_digest=sha256_text(text),
        date_filed="   ",
    )
    assert seen_as_of == [None]
    assert out["mentioned_person"] == [POSNER_ENT]
    spans = json.loads(out["person_occurrences"])
    assert spans == [
        [6, 20, POSNER_ENT, "Richard Posner", "MATCHED", 0.85],
        [27, 37, None, "Bad Entity", "NIL", 0.0],
    ]


def test_live_roster_verification_against_pinned_data_spicygov_ai() -> None:
    """Live integration check against pinned CourtListener + seed-v32 SpicyEntities Parquets."""
    try:
        roster = FederalJudgeRoster.from_parquet(
            court_people_path=PINNED_COURT_PEOPLE_URL,
            court_positions_path=PINNED_COURT_PEOPLE_POSITIONS_URL,
            entity_identifiers_path=PINNED_ENTITY_IDENTIFIERS_URL,
            court_courts_path=PINNED_COURT_COURTS_URL,
        )
    except (duckdb.IOException, OSError) as exc:
        pytest.skip(f"Live data.spicygov.ai unreachable in offline environment: {exc}")

    # Live seed-v32 has exactly 5,265 courtlistener_person judge mappings.
    assert roster.entity_mapping_count == 5265
    # P0-3: strictly federal courts only (~6,200 tenures, excluding ~15,170 state/non-federal positions!).
    assert 5_500 <= roster.tenure_count <= 7_000
    assert roster.active_judges("ny", "1925-06-01") == []

    # P0-1 live: Augustus Noble Hand recess (1927-05-19) -> ca2 "Hand" on 1927-07-01 is AMBIGUOUS!
    hand_1927 = roster.resolve_author_str("Hand", "ca2", "1927-07-01")
    assert hand_1927.author_resolution_status == "ambiguous"
    assert hand_1927.author_candidate_count == 2

    # P0-1 live: Irving Kaufman recess (1949-10-21) -> nysd "Kaufman" on 1949-12-01 is AMBIGUOUS!
    kaufman_1949 = roster.resolve_author_str("Kaufman", "nysd", "1949-12-01")
    assert kaufman_1949.author_resolution_status == "ambiguous"
    assert kaufman_1949.author_candidate_count == 2

    # P0-1 live: Recess-appointed Thurgood Marshall (ca2) & Potter Stewart (scotus) resolve cleanly!
    marshall_recess = roster.resolve_author_str("Marshall", "ca2", "1962-03-01")
    assert marshall_recess.author_resolution_status == "resolved"
    assert marshall_recess.author_courtlistener_person_id == "2054"

    stewart_recess = roster.resolve_author_str("Stewart", "scotus", "1959-01-15")
    assert stewart_recess.author_resolution_status == "resolved"
    assert stewart_recess.author_courtlistener_person_id == "3109"

    # Live ca2 1940 Learned + Augustus Hand MUST abstain as AMBIGUOUS; 1955 resolves to Learned (1352).
    assert roster.resolve_author_str("Hand", "ca2", "1940-06-10").author_resolution_status == "ambiguous"
    hand_1955 = roster.resolve_author_str("Hand", "ca2", "1955-06-24")
    assert hand_1955.author_resolution_status == "resolved"
    assert hand_1955.author_courtlistener_person_id == "1352"

    # P1-1 live: Hyphenated federal surnames resolve cleanly!
    assert roster.resolve_author_str("Kollar-Kotelly", "dcd", "2008-05-01").author_courtlistener_person_id == "1810"
    assert roster.resolve_author_str("Perez-Gimenez", "prd", "2010-05-01").author_courtlistener_person_id == "2542"
    assert roster.resolve_author_str("Campbell-Smith", "uscfc", "2016-05-01").author_courtlistener_person_id == "10142"

    # P0-2 live: "Smith, C." on ca8 MUST NOT resolve to Lavenski R. Smith!
    assert roster.resolve_author_str("Smith, C.", "ca8", "2004-03-11").author_resolution_status == "nil"

    # Live ca7 Posner resolves to 2606; visiting Posner on ca2 abstains NIL; txed Justice -> 1689!
    assert roster.resolve_author_str("Posner", "ca7", "1989-02-24").author_courtlistener_person_id == "2606"
    assert roster.resolve_author_str("Posner", "ca2", "1989-02-24").author_resolution_status == "nil"
    assert roster.resolve_author_str("Justice", "txed", "1980-06-01").author_courtlistener_person_id == "1689"
    assert roster.resolve_author_str("Judge", "cit", "1988-01-12").author_resolution_status == "nil"
