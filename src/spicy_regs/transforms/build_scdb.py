"""Build receipts-free Supreme Court Database (SCDB) Parquet tables (``scdb_cases``, ``scdb_justice_votes``).

Combines the official Modern release (``SCDB_2026_01``, Terms 1946-2025, UTF-8) and Legacy release
(``SCDB_Legacy_07``, Terms 1791-1945, Windows-1252) from Penn State Law / Washington University in
St. Louis into two typed zstd Parquet tables:

* ``scdb_cases``: one row per SCDB case (``case_id`` = CourtListener ``scdb_id``), covering 1791-2025
  with typed decision/argument dates, vote counts, decision direction, issue areas, citations, and
  literal source strings preserved alongside parsed values.
* ``scdb_justice_votes``: one row per ``(case_id, justice)`` pair, covering individual justice votes,
  opinion authorship/concurrences, ideological direction, and majority alignment (preserving the 25
  Legacy ``justice = -99`` sentinel rows with no recorded individual votes).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from datetime import date, datetime
import hashlib
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter

FAMILY = "scdb-supreme-court"
CASES_TABLE = "scdb_cases"
JUSTICE_VOTES_TABLE = "scdb_justice_votes"
TABLES: tuple[str, ...] = (CASES_TABLE, JUSTICE_VOTES_TABLE)

ROW_GROUP_SIZE = 50_000
ZIP_MAGIC = b"PK\x03\x04"
_INT_RE = re.compile(r"^-?[0-9]+$")
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

SCDB_CASES_SCHEMA = pa.schema(
    [
        ("case_id", pa.string()),
        ("docket_id", pa.string()),
        ("case_issues_id", pa.string()),
        ("vote_id", pa.string()),
        ("term", pa.int64()),
        ("natural_court", pa.int64()),
        ("chief", pa.string()),
        ("docket", pa.string()),
        ("case_name", pa.string()),
        ("date_decision", pa.date32()),
        ("date_decision_raw", pa.string()),
        ("date_argument", pa.date32()),
        ("date_argument_raw", pa.string()),
        ("date_rearg", pa.date32()),
        ("date_rearg_raw", pa.string()),
        ("decision_type", pa.int64()),
        ("us_cite", pa.string()),
        ("sct_cite", pa.string()),
        ("led_cite", pa.string()),
        ("lexis_cite", pa.string()),
        ("petitioner", pa.int64()),
        ("petitioner_state", pa.int64()),
        ("respondent", pa.int64()),
        ("respondent_state", pa.int64()),
        ("jurisdiction", pa.int64()),
        ("admin_action", pa.int64()),
        ("admin_action_state", pa.int64()),
        ("three_judge_fdc", pa.int64()),
        ("case_origin", pa.int64()),
        ("case_origin_state", pa.int64()),
        ("case_source", pa.int64()),
        ("case_source_state", pa.int64()),
        ("lc_disagreement", pa.int64()),
        ("cert_reason", pa.int64()),
        ("lc_disposition", pa.int64()),
        ("lc_disposition_direction", pa.int64()),
        ("declaration_uncon", pa.int64()),
        ("case_disposition", pa.int64()),
        ("case_disposition_unusual", pa.int64()),
        ("party_winning", pa.int64()),
        ("precedent_alteration", pa.int64()),
        ("vote_unclear", pa.int64()),
        ("issue", pa.int64()),
        ("issue_area", pa.int64()),
        ("decision_direction", pa.int64()),
        ("decision_direction_dissent", pa.int64()),
        ("authority_decision_1", pa.int64()),
        ("authority_decision_2", pa.int64()),
        ("law_type", pa.int64()),
        ("law_supp", pa.int64()),
        ("law_minor", pa.string()),
        ("maj_opin_writer", pa.int64()),
        ("maj_opin_assigner", pa.int64()),
        ("split_vote", pa.int64()),
        ("maj_votes", pa.int64()),
        ("min_votes", pa.int64()),
        ("dataset_era", pa.string()),
        ("release_version", pa.string()),
        ("source_sha256", pa.string()),
    ]
)

SCDB_JUSTICE_VOTES_SCHEMA = pa.schema(
    [
        ("case_id", pa.string()),
        ("docket_id", pa.string()),
        ("case_issues_id", pa.string()),
        ("vote_id", pa.string()),
        ("term", pa.int64()),
        ("date_decision", pa.date32()),
        ("date_decision_raw", pa.string()),
        ("us_cite", pa.string()),
        ("sct_cite", pa.string()),
        ("led_cite", pa.string()),
        ("lexis_cite", pa.string()),
        ("docket", pa.string()),
        ("case_name", pa.string()),
        ("chief", pa.string()),
        ("maj_votes", pa.int64()),
        ("min_votes", pa.int64()),
        ("decision_direction", pa.int64()),
        ("issue_area", pa.int64()),
        ("split_vote", pa.int64()),
        ("justice", pa.int64()),
        ("justice_name", pa.string()),
        ("vote", pa.int64()),
        ("opinion", pa.int64()),
        ("direction", pa.int64()),
        ("majority", pa.int64()),
        ("first_agreement", pa.int64()),
        ("second_agreement", pa.int64()),
        ("dataset_era", pa.string()),
        ("release_version", pa.string()),
        ("source_sha256", pa.string()),
    ]
)

SCHEMAS: dict[str, pa.Schema] = {
    CASES_TABLE: SCDB_CASES_SCHEMA,
    JUSTICE_VOTES_TABLE: SCDB_JUSTICE_VOTES_SCHEMA,
}


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _validate_archive_file(path: Path, *, max_zip_bytes: int, max_csv_bytes: int) -> str:
    """Guard regular-file identity, suffix/magic, and byte limit before hashing or reading."""
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"SCDB archive path must be a regular file: {path}")
    size = path.stat().st_size
    if size == 0:
        raise ValueError(f"SCDB archive {path.name} is empty")
    suffix = path.suffix.lower()
    if suffix == ".zip":
        if size > max_zip_bytes:
            raise ValueError(f"SCDB ZIP archive {path.name} ({size:,} B) exceeds {max_zip_bytes:,} B limit")
        return "zip"
    if suffix == ".csv":
        if size > max_csv_bytes:
            raise ValueError(f"SCDB CSV file {path.name} ({size:,} B) exceeds {max_csv_bytes:,} B limit")
        return "csv"
    if suffix == "":
        # Content-addressed CentralRawArchiveStore blobs (objects/sha256/<ab>/<64-hex>) carry no filename suffix.
        if size > max_zip_bytes:
            raise ValueError(f"SCDB ZIP archive {path.name} ({size:,} B) exceeds {max_zip_bytes:,} B limit")
        with path.open("rb") as handle:
            magic = handle.read(len(ZIP_MAGIC))
        if magic != ZIP_MAGIC:
            raise ValueError(
                f"Unsupported SCDB archive {path.name}: expected .zip/.csv suffix or ZIP magic prefix {ZIP_MAGIC!r}"
            )
        return "cas_zip"
    raise ValueError(f"Unsupported SCDB archive suffix for {path.name}; expected .zip or .csv")


def _prepare_edition_archive(
    path: Path,
    *,
    key: str,
    expected_sha: str | None,
    max_zip_bytes: int,
    max_csv_bytes: int,
) -> tuple[str, str]:
    """Validate file identity/size bounds before computing SHA-256 and checking any pinned digest."""
    if expected_sha is not None and not _SHA256_RE.fullmatch(expected_sha):
        raise ValueError(f"Invalid expected SHA-256 for {key}: {expected_sha!r}")
    archive_kind = _validate_archive_file(path, max_zip_bytes=max_zip_bytes, max_csv_bytes=max_csv_bytes)
    observed_sha = _file_sha256(path)
    if expected_sha is not None and observed_sha != expected_sha:
        raise ValueError(f"SCDB {key} SHA-256 {observed_sha} differs from expected {expected_sha}")
    return archive_kind, observed_sha


def _iter_edition_rows(
    path: Path,
    *,
    archive_kind: str,
    edition_key: str,
    member_name: str,
    observed_sha: str,
    check_member_name: bool,
    staging_root: Path,
) -> Iterator[dict[str, str]]:
    """Stream validated SCDB CSV rows, staging extensionless CAS ZIP blobs with a ``.zip`` suffix."""
    from spicy_docs.sources.scdb import iter_scdb_rows

    if archive_kind != "cas_zip":
        yield from iter_scdb_rows(
            path,
            edition_key=edition_key,
            expected_sha256=observed_sha,
            check_member_name=check_member_name,
        )
        return
    with TemporaryDirectory(dir=staging_root, prefix=f".scdb-{edition_key}-") as tmp_dir:
        staged_zip = Path(tmp_dir) / f"{member_name}.zip"
        shutil.copyfile(path, staged_zip)
        yield from iter_scdb_rows(
            staged_zip,
            edition_key=edition_key,
            expected_sha256=observed_sha,
            check_member_name=check_member_name,
        )


def _str_or_none(raw: str) -> str | None:
    return None if raw == "" else raw


def _int_or_none(raw: str, *, field: str, case_id: str) -> int | None:
    if raw == "":
        return None
    if not _INT_RE.fullmatch(raw):
        raise ValueError(f"SCDB case {case_id!r} column {field!r}: unsupported integer {raw!r}")
    return int(raw)


def _date_or_none(raw: str, *, field: str, case_id: str) -> date | None:
    if raw == "":
        return None
    try:
        return datetime.strptime(raw, "%m/%d/%Y").date()
    except ValueError as exc:
        raise ValueError(f"SCDB case {case_id!r} column {field!r}: unsupported M/D/YYYY date {raw!r}") from exc


def _map_case_row(row: Mapping[str, str], *, era: str, release_version: str, source_sha256: str) -> dict[str, Any]:
    case_id = row["caseId"].strip()
    if not case_id:
        raise ValueError("SCDB case row has empty caseId")
    return {
        "case_id": case_id,
        "docket_id": _str_or_none(row["docketId"]),
        "case_issues_id": _str_or_none(row["caseIssuesId"]),
        "vote_id": _str_or_none(row["voteId"]),
        "term": _int_or_none(row["term"], field="term", case_id=case_id),
        "natural_court": _int_or_none(row["naturalCourt"], field="naturalCourt", case_id=case_id),
        "chief": _str_or_none(row["chief"]),
        "docket": _str_or_none(row["docket"]),
        "case_name": _str_or_none(row["caseName"]),
        "date_decision": _date_or_none(row["dateDecision"], field="dateDecision", case_id=case_id),
        "date_decision_raw": _str_or_none(row["dateDecision"]),
        "date_argument": _date_or_none(row["dateArgument"], field="dateArgument", case_id=case_id),
        "date_argument_raw": _str_or_none(row["dateArgument"]),
        "date_rearg": _date_or_none(row["dateRearg"], field="dateRearg", case_id=case_id),
        "date_rearg_raw": _str_or_none(row["dateRearg"]),
        "decision_type": _int_or_none(row["decisionType"], field="decisionType", case_id=case_id),
        "us_cite": _str_or_none(row["usCite"]),
        "sct_cite": _str_or_none(row["sctCite"]),
        "led_cite": _str_or_none(row["ledCite"]),
        "lexis_cite": _str_or_none(row["lexisCite"]),
        "petitioner": _int_or_none(row["petitioner"], field="petitioner", case_id=case_id),
        "petitioner_state": _int_or_none(row["petitionerState"], field="petitionerState", case_id=case_id),
        "respondent": _int_or_none(row["respondent"], field="respondent", case_id=case_id),
        "respondent_state": _int_or_none(row["respondentState"], field="respondentState", case_id=case_id),
        "jurisdiction": _int_or_none(row["jurisdiction"], field="jurisdiction", case_id=case_id),
        "admin_action": _int_or_none(row["adminAction"], field="adminAction", case_id=case_id),
        "admin_action_state": _int_or_none(row["adminActionState"], field="adminActionState", case_id=case_id),
        "three_judge_fdc": _int_or_none(row["threeJudgeFdc"], field="threeJudgeFdc", case_id=case_id),
        "case_origin": _int_or_none(row["caseOrigin"], field="caseOrigin", case_id=case_id),
        "case_origin_state": _int_or_none(row["caseOriginState"], field="caseOriginState", case_id=case_id),
        "case_source": _int_or_none(row["caseSource"], field="caseSource", case_id=case_id),
        "case_source_state": _int_or_none(row["caseSourceState"], field="caseSourceState", case_id=case_id),
        "lc_disagreement": _int_or_none(row["lcDisagreement"], field="lcDisagreement", case_id=case_id),
        "cert_reason": _int_or_none(row["certReason"], field="certReason", case_id=case_id),
        "lc_disposition": _int_or_none(row["lcDisposition"], field="lcDisposition", case_id=case_id),
        "lc_disposition_direction": _int_or_none(
            row["lcDispositionDirection"], field="lcDispositionDirection", case_id=case_id
        ),
        "declaration_uncon": _int_or_none(row["declarationUncon"], field="declarationUncon", case_id=case_id),
        "case_disposition": _int_or_none(row["caseDisposition"], field="caseDisposition", case_id=case_id),
        "case_disposition_unusual": _int_or_none(
            row["caseDispositionUnusual"], field="caseDispositionUnusual", case_id=case_id
        ),
        "party_winning": _int_or_none(row["partyWinning"], field="partyWinning", case_id=case_id),
        "precedent_alteration": _int_or_none(row["precedentAlteration"], field="precedentAlteration", case_id=case_id),
        "vote_unclear": _int_or_none(row["voteUnclear"], field="voteUnclear", case_id=case_id),
        "issue": _int_or_none(row["issue"], field="issue", case_id=case_id),
        "issue_area": _int_or_none(row["issueArea"], field="issueArea", case_id=case_id),
        "decision_direction": _int_or_none(row["decisionDirection"], field="decisionDirection", case_id=case_id),
        "decision_direction_dissent": _int_or_none(
            row["decisionDirectionDissent"], field="decisionDirectionDissent", case_id=case_id
        ),
        "authority_decision_1": _int_or_none(row["authorityDecision1"], field="authorityDecision1", case_id=case_id),
        "authority_decision_2": _int_or_none(row["authorityDecision2"], field="authorityDecision2", case_id=case_id),
        "law_type": _int_or_none(row["lawType"], field="lawType", case_id=case_id),
        "law_supp": _int_or_none(row["lawSupp"], field="lawSupp", case_id=case_id),
        "law_minor": _str_or_none(row["lawMinor"]),
        "maj_opin_writer": _int_or_none(row["majOpinWriter"], field="majOpinWriter", case_id=case_id),
        "maj_opin_assigner": _int_or_none(row["majOpinAssigner"], field="majOpinAssigner", case_id=case_id),
        "split_vote": _int_or_none(row["splitVote"], field="splitVote", case_id=case_id),
        "maj_votes": _int_or_none(row["majVotes"], field="majVotes", case_id=case_id),
        "min_votes": _int_or_none(row["minVotes"], field="minVotes", case_id=case_id),
        "dataset_era": era,
        "release_version": release_version,
        "source_sha256": source_sha256,
    }


def _map_justice_row(row: Mapping[str, str], *, era: str, release_version: str, source_sha256: str) -> dict[str, Any]:
    case_id = row["caseId"].strip()
    if not case_id:
        raise ValueError("SCDB justice-vote row has empty caseId")
    justice = _int_or_none(row["justice"], field="justice", case_id=case_id)
    if justice is None:
        raise ValueError(f"SCDB case {case_id!r} justice-vote row is missing justice code")
    return {
        "case_id": case_id,
        "docket_id": _str_or_none(row["docketId"]),
        "case_issues_id": _str_or_none(row["caseIssuesId"]),
        "vote_id": _str_or_none(row["voteId"]),
        "term": _int_or_none(row["term"], field="term", case_id=case_id),
        "date_decision": _date_or_none(row["dateDecision"], field="dateDecision", case_id=case_id),
        "date_decision_raw": _str_or_none(row["dateDecision"]),
        "us_cite": _str_or_none(row["usCite"]),
        "sct_cite": _str_or_none(row["sctCite"]),
        "led_cite": _str_or_none(row["ledCite"]),
        "lexis_cite": _str_or_none(row["lexisCite"]),
        "docket": _str_or_none(row["docket"]),
        "case_name": _str_or_none(row["caseName"]),
        "chief": _str_or_none(row["chief"]),
        "maj_votes": _int_or_none(row["majVotes"], field="majVotes", case_id=case_id),
        "min_votes": _int_or_none(row["minVotes"], field="minVotes", case_id=case_id),
        "decision_direction": _int_or_none(row["decisionDirection"], field="decisionDirection", case_id=case_id),
        "issue_area": _int_or_none(row["issueArea"], field="issueArea", case_id=case_id),
        "split_vote": _int_or_none(row["splitVote"], field="splitVote", case_id=case_id),
        "justice": justice,
        "justice_name": _str_or_none(row["justiceName"]),
        "vote": _int_or_none(row["vote"], field="vote", case_id=case_id),
        "opinion": _int_or_none(row["opinion"], field="opinion", case_id=case_id),
        "direction": _int_or_none(row["direction"], field="direction", case_id=case_id),
        "majority": _int_or_none(row["majority"], field="majority", case_id=case_id),
        "first_agreement": _int_or_none(row["firstAgreement"], field="firstAgreement", case_id=case_id),
        "second_agreement": _int_or_none(row["secondAgreement"], field="secondAgreement", case_id=case_id),
        "dataset_era": era,
        "release_version": release_version,
        "source_sha256": source_sha256,
    }


def _write_table_atomically(rows: list[dict[str, Any]], out_path: Path, schema: pa.Schema) -> int:
    tmp_path = out_path.parent / f".{out_path.name}.{uuid4().hex}.tmp"
    try:
        with ParquetWriter(tmp_path, schema, compression="zstd") as writer:
            for offset in range(0, len(rows), ROW_GROUP_SIZE):
                chunk = rows[offset : offset + ROW_GROUP_SIZE]
                table = pa.Table.from_pylist(chunk, schema=schema)
                writer.write_table(table, row_group_size=ROW_GROUP_SIZE)
        actual = pq.read_schema(tmp_path)
        if not actual.equals(schema):
            raise ValueError(f"{out_path.name}: written Parquet schema differs from declared schema")
        tmp_path.replace(out_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return out_path.stat().st_size


def build_scdb_tables(
    edition_paths: Mapping[str, Path],
    output_dir: Path,
    *,
    expected_sha256s: Mapping[str, str] | None = None,
    check_member_name: bool = True,
) -> tuple[list[Path], dict[str, Any]]:
    """Build ``scdb_cases.parquet`` and ``scdb_justice_votes.parquet`` from Modern + Legacy SCDB archives."""
    from spicy_docs.sources.scdb import EDITIONS, MAX_CSV_BYTES, MAX_ZIP_BYTES

    required_keys = (
        "legacy_case_centered",
        "modern_case_centered",
        "legacy_justice_centered",
        "modern_justice_centered",
    )
    if missing := [key for key in required_keys if key not in edition_paths]:
        raise ValueError(f"SCDB build missing required edition archive(s): {', '.join(missing)}")

    dest_dir = Path(output_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)

    case_rows: list[dict[str, Any]] = []
    seen_case_ids: set[str] = set()
    era_case_counts: dict[str, int] = {}

    for key in ("legacy_case_centered", "modern_case_centered"):
        edition = EDITIONS[key]
        path = Path(edition_paths[key])
        expected_sha = None if expected_sha256s is None else expected_sha256s.get(key)
        archive_kind, observed_sha = _prepare_edition_archive(
            path,
            key=key,
            expected_sha=expected_sha,
            max_zip_bytes=MAX_ZIP_BYTES,
            max_csv_bytes=MAX_CSV_BYTES,
        )
        count = 0
        for raw in _iter_edition_rows(
            path,
            archive_kind=archive_kind,
            edition_key=key,
            member_name=edition.member_name,
            observed_sha=observed_sha,
            check_member_name=check_member_name,
            staging_root=dest_dir,
        ):
            mapped = _map_case_row(
                raw,
                era=edition.era,
                release_version=edition.release_version,
                source_sha256=observed_sha,
            )
            cid = mapped["case_id"]
            if cid in seen_case_ids:
                raise ValueError(f"Duplicate SCDB case_id {cid!r} across case-centered editions")
            seen_case_ids.add(cid)
            case_rows.append(mapped)
            count += 1
        era_case_counts[edition.era] = count

    if not case_rows:
        raise ValueError("SCDB case-centered build produced zero rows")

    justice_rows: list[dict[str, Any]] = []
    seen_justice_keys: set[tuple[str, int]] = set()
    era_justice_counts: dict[str, int] = {}
    sentinel_minus_99_rows = 0

    for key in ("legacy_justice_centered", "modern_justice_centered"):
        edition = EDITIONS[key]
        path = Path(edition_paths[key])
        expected_sha = None if expected_sha256s is None else expected_sha256s.get(key)
        archive_kind, observed_sha = _prepare_edition_archive(
            path,
            key=key,
            expected_sha=expected_sha,
            max_zip_bytes=MAX_ZIP_BYTES,
            max_csv_bytes=MAX_CSV_BYTES,
        )
        count = 0
        for raw in _iter_edition_rows(
            path,
            archive_kind=archive_kind,
            edition_key=key,
            member_name=edition.member_name,
            observed_sha=observed_sha,
            check_member_name=check_member_name,
            staging_root=dest_dir,
        ):
            mapped = _map_justice_row(
                raw,
                era=edition.era,
                release_version=edition.release_version,
                source_sha256=observed_sha,
            )
            pair = (mapped["case_id"], int(mapped["justice"]))
            if pair in seen_justice_keys:
                raise ValueError(f"Duplicate SCDB justice vote key {pair!r} across justice-centered editions")
            seen_justice_keys.add(pair)
            if pair[1] == -99:
                sentinel_minus_99_rows += 1
            justice_rows.append(mapped)
            count += 1
        era_justice_counts[edition.era] = count

    if not justice_rows:
        raise ValueError("SCDB justice-centered build produced zero rows")

    cases_path = dest_dir / f"{CASES_TABLE}.parquet"
    votes_path = dest_dir / f"{JUSTICE_VOTES_TABLE}.parquet"
    cases_bytes = _write_table_atomically(case_rows, cases_path, SCDB_CASES_SCHEMA)
    votes_bytes = _write_table_atomically(justice_rows, votes_path, SCDB_JUSTICE_VOTES_SCHEMA)

    terms = [int(r["term"]) for r in case_rows if r["term"] is not None]
    post_2019_cases = sum(1 for r in case_rows if r["term"] is not None and int(r["term"]) >= 2019)
    stats: dict[str, Any] = {
        "family": FAMILY,
        "tables": {
            CASES_TABLE: {
                "rows": len(case_rows),
                "output_bytes": cases_bytes,
                "era_counts": era_case_counts,
                "min_term": min(terms) if terms else None,
                "max_term": max(terms) if terms else None,
                "post_2019_cases": post_2019_cases,
            },
            JUSTICE_VOTES_TABLE: {
                "rows": len(justice_rows),
                "output_bytes": votes_bytes,
                "era_counts": era_justice_counts,
                "sentinel_minus_99_rows": sentinel_minus_99_rows,
            },
        },
    }
    return [cases_path, votes_path], stats
