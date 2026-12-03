#!/usr/bin/env python3
"""Hold the live published tables to their declared cross-table joins (``spicy_regs.table_joins``).

Each declared join counts its distinct non-null child keys and those absent from
the parent. A join fails below its floor, the baseline rate truncated to four
decimals, so a new orphan or a narrowed parent shows as a failing number. A
join reports a few orphans beyond those its floor admits as LAG
(``Join.lag_allowance``) rather than failing, since a growing child can name a
key its parent publishes a run later. A declared-empty child that now publishes
keys fails too, until its baseline is recorded. Each key projection is scanned
once and retained in DuckDB only until its last join. HTTP 404 is reported per
join, never as zero keys.

For scheduled CI across multi-GB / multi-million-row tables, ``--bounded-rows``
bounds huge child projections deterministically (keeping full-table scans for
all tables below the row/byte thresholds and using exact Parquet min/max range
pushdown when both child and parent exceed the threshold), ``--workers``
prefetches independent projections concurrently into local spill Parquet files,
and ``--join-timeout-seconds`` / ``--max-runtime-seconds`` enforce fail-closed
time budgets so receipts are always written. ``--record`` requires full scans.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date
from functools import cache
import json
import math
import os
from pathlib import Path
from queue import Empty, Queue
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time

import duckdb
import httpx

from spicy_regs import output_ledger, table_joins
from spicy_regs.duckdb_settings import INTERACTIVE_HTTP_RETRIES, PUBLIC_HTTP_RETRIES, load_public_http
from spicy_regs.sources import publication

EXIT_UNREACHABLE = 3
FAILING = ("BELOW", "UNBASELINED", "EMPTIED", "MULTIPLICITY", "TIMEOUT")
REPO_ROOT = Path(__file__).resolve().parents[1]
MEASUREMENTS = REPO_ROOT / "src/spicy_regs/join_measurements.json"
#: Fields describing the declaration before this measurement, not the measurement itself.
_DECLARATION_FIELDS = ("status", "floor_pct", "baseline_keys", "baseline_missing")
DEFAULT_BOUNDED_THRESHOLD_ROWS = 2_000_000
DEFAULT_BOUNDED_THRESHOLD_BYTES = 100_000_000


def previous_record(commit: str) -> dict:
    """Read the comparison commit's generated registry, never execute its code."""
    if not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", commit):
        raise ValueError("--changed-since requires a full Git commit SHA")
    result = subprocess.run(
        ["git", "show", f"{commit}:src/spicy_regs/table_joins.json"], cwd=REPO_ROOT,
        capture_output=True, text=True, check=False,
    )
    if result.returncode:
        raise ValueError("Cannot read the comparison commit's table_joins.json; fetch the base commit first")
    return json.loads(result.stdout)


def changed_joins(joins: Iterable[table_joins.Join], previous: dict) -> tuple[list[table_joins.Join], list[str]]:
    """Select every new or changed declaration, including baseline and evidence changes.

    This bounds PR reads; a run without it checks the whole registry.
    Removed declarations are reported separately rather than treated as checks.
    """
    if (previous.get("format") != table_joins.RECORD_FORMAT or previous.get("version") != 1
            or not isinstance(previous.get("joins"), list)):
        raise ValueError("Comparison registry has an unsupported format")
    before = {}
    for record in previous["joins"]:
        if not isinstance(record, dict):
            raise ValueError("Comparison registry has an invalid join")
        for side in ("child", "parent"):
            columns = record.get(f"{side}_columns")
            if (not isinstance(record.get(side), str) or not isinstance(columns, list) or not columns
                    or not all(isinstance(column, str) and column for column in columns)):
                raise ValueError("Comparison registry has an invalid join identity")
        name = (f"{record['child']}.{'+'.join(record['child_columns'])} -> "
                f"{record['parent']}.{'+'.join(record['parent_columns'])}")
        if name in before:
            raise ValueError("Comparison registry repeats a join identity")
        before[name] = record
    current = list(joins)
    selected = [join for join in current if before.get(join.name) != table_joins.record(join)]
    removed = sorted(set(before) - {join.name for join in current})
    return selected, removed


@dataclass(frozen=True)
class TableURLs:
    base: str
    selected: dict[str, list[str]]
    stats: dict[str, tuple[int, int]] = field(default_factory=dict)

    def __call__(self, table: str) -> list[str]:
        return self.selected.get(table, [f"{self.base}/{table}.parquet"])


def table_urls(base_url: str) -> TableURLs:
    """Resolve each table once: through the publication index, then the rulemaking pointer, else its legacy key."""
    base = base_url.rstrip("/")
    index = publication.load_index(base)
    selected = publication.published_urls(base, index=index)
    stats: dict[str, tuple[int, int]] = {}
    for entry in index.get("families", {}).values():
        for filename, descriptor in entry.get("tables", {}).items():
            if not filename.endswith(".parquet"):
                continue
            rows = int(descriptor.get("rows") or 0)
            byte_size = int(descriptor.get("byteSize") or 0)
            stats[filename.removesuffix(".parquet")] = (rows, byte_size)
    return TableURLs(base, selected, stats)


def connect(*, threads: int = 16, bounded_retries: bool = False) -> duckdb.DuckDBPyConnection:
    """Bound public reads: reuse HTTP connections, cache Parquet footers, and read only column pages."""
    con = duckdb.connect(config={"custom_user_agent": "spicy-regs-join-check/1"})
    load_public_http(con, INTERACTIVE_HTTP_RETRIES if bounded_retries else PUBLIC_HTTP_RETRIES)
    if ca_cert := (os.environ.get("SSL_CERT_FILE") or os.environ.get("CURL_CA_BUNDLE")):
        con.execute("SET ca_cert_file = ?", [ca_cert])
    con.execute(f"SET threads = {max(1, int(threads))}; SET httpfs_connection_caching = true")
    con.execute("SET enable_http_metadata_cache = true; SET parquet_metadata_cache = true")
    if bounded_retries:
        con.execute("SET http_timeout = 30")
    # A small immutable file is cheaper as one GET than as many row-group
    # requests. Never fall back to downloading an entire large Parquet file.
    con.execute("SET force_download_threshold = 33554432; SET auto_fallback_to_full_download = false")
    return con


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_scalar(value: object) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Non-finite float cannot be formatted as SQL scalar: {value!r}")
        return repr(value)
    return _literal(str(value))


_INTEGER_TYPES = frozenset({
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
})
_FLOAT_TYPES = frozenset({"FLOAT", "DOUBLE"})
_TIMESTAMP_TYPES = frozenset({
    "TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP WITH TIME ZONE",
})


def _range_types_compatible(child_type: str | None, parent_type: str | None) -> bool:
    """Return True only when DuckDB ``BETWEEN`` on ``parent_type`` preserves ordering of ``child_type``."""
    if not child_type or not parent_type:
        return False
    ct, pt = child_type.upper(), parent_type.upper()
    if ct in _INTEGER_TYPES and pt in _INTEGER_TYPES:
        return True
    if ct in _FLOAT_TYPES and pt in _FLOAT_TYPES:
        return True
    if ct == "VARCHAR" and pt == "VARCHAR":
        return True
    if ct == "DATE" and pt == "DATE":
        return True
    if ct == pt and (ct in _TIMESTAMP_TYPES or ct.startswith("DECIMAL")):
        return True
    return False


# The table, ordered key columns, normalized transforms, row limit, and (for bounded scans only)
# pre-limit child filter identify a scan. Unbounded scans leave bound_filter empty so multiple
# child filters share one grouped Parquet read.
ChildFilter = tuple[tuple[str, str], ...]
Key = tuple[str, tuple[str, ...], tuple[str, ...], int, ChildFilter]
_METRICS = ("child_input_rows", "child_nonnull_rows", "parent_input_rows", "parent_distinct_keys",
            "parent_duplicate_keys", "max_parent_multiplicity", "max_matched_parent_multiplicity",
            "inner_join_rows", "left_join_nonnull_rows")


def _norm_transforms(transforms: tuple[str, ...]) -> tuple[str, ...]:
    if not transforms or all(t == "identity" for t in transforms):
        return ()
    return transforms


def _is_large_table(table: str, stats: dict[str, tuple[int, int]] | None,
                    threshold_rows: int, threshold_bytes: int, *, min_rows: int = 0) -> bool:
    if not stats or table not in stats:
        return False
    rows, byte_size = stats[table]
    if min_rows > 0 and rows <= min_rows:
        return False
    return (threshold_rows > 0 and rows > threshold_rows) or (threshold_bytes > 0 and byte_size > threshold_bytes)


def _keys(join: table_joins.Join, *, child_limit: int = 0) -> tuple[Key, Key]:
    bound_filter = join.child_filter if child_limit > 0 else ()
    return (
        (join.measured_via or join.child, join.child_columns, _norm_transforms(join.child_transforms),
         child_limit, bound_filter),
        (join.parent, join.parent_columns, _norm_transforms(join.parent_transforms), 0, ()),
    )


def _key_names(key: Key) -> list[str]:
    return [f"k{i}" for i in range(len(key[1]))]


def _grouped(key: Key, urls: list[str], filters: Sequence[ChildFilter], *,
             range_bounds: tuple[str, object, object] | None = None) -> str:
    _, cols, transforms, limit_rows, bound_filter = key
    eff_transforms = transforms or ("identity",) * len(cols)
    columns = [
        f"{table_joins.key_expression(_quote(col), tf)} AS {alias}"
        for col, tf, alias in zip(cols, eff_transforms, _key_names(key), strict=True)
    ]
    filter_cols: list[str] = []
    for i, conditions in enumerate(filters):
        for col, _ in conditions:
            if col not in cols and col not in filter_cols:
                filter_cols.append(col)
        predicate = " AND ".join(f"{_quote(col)} = {_literal(val)}" for col, val in conditions)
        count = f"count(*) FILTER (WHERE {predicate})" if predicate else "count(*)"
        columns.append(f"{count} AS n{i}")
    # Keep the null-key groups for raw input counts, but never join them.
    group_by = ", ".join(str(i + 1) for i in range(len(cols)))
    scan = publication.parquet_scan(urls)
    if limit_rows > 0:
        for col, _ in bound_filter:
            if col not in cols and col not in filter_cols:
                filter_cols.append(col)
        needed = ", ".join(_quote(c) for c in dict.fromkeys([*cols, *filter_cols]))
        if bound_filter:
            bound_pred = " AND ".join(f"{_quote(col)} = {_literal(val)}" for col, val in bound_filter)
            source = f"(SELECT {needed} FROM {scan} WHERE {bound_pred} LIMIT {int(limit_rows)})"
        else:
            source = f"(SELECT {needed} FROM {scan} LIMIT {int(limit_rows)})"
    elif range_bounds is not None:
        rcol, rmin, rmax = range_bounds
        source = f"(SELECT * FROM {scan} WHERE {_quote(rcol)} BETWEEN {_sql_scalar(rmin)} AND {_sql_scalar(rmax)})"
    else:
        source = scan
    return f"SELECT {', '.join(columns)} FROM {source} GROUP BY {group_by}"


def _join_sql(key: Key, child: str, parent: str, child_count: str, parent_count: str) -> str:
    names = _key_names(key)
    cols = ", ".join(names)
    nonnull = " AND ".join(f"{col} IS NOT NULL" for col in names)
    return f"""
        WITH c0 AS ({child}), p0 AS ({parent}),
             c AS (SELECT {cols}, {child_count} AS n FROM c0 WHERE {child_count}>0 AND {nonnull}),
             p AS (SELECT {cols}, {parent_count} AS n FROM p0 WHERE {parent_count}>0 AND {nonnull}),
             j AS (SELECT {cols}, c.n AS child_rows, coalesce(p.n, 0) AS parent_rows
                   FROM c LEFT JOIN p USING ({cols}))
        SELECT count(*) AS keys, count(*) FILTER (WHERE parent_rows=0) AS missing,
               arg_min(concat_ws('|', {cols}), row({cols}), 3) FILTER (WHERE parent_rows=0) AS examples,
               (SELECT coalesce(sum({child_count}),0) FROM c0) AS child_input_rows,
               coalesce(sum(child_rows),0) AS child_nonnull_rows,
               (SELECT coalesce(sum({parent_count}),0) FROM p0) AS parent_input_rows,
               (SELECT count(*) FROM p) AS parent_distinct_keys,
               (SELECT count(*) FROM p WHERE n>1) AS parent_duplicate_keys,
               coalesce((SELECT max(n) FROM p),0) AS max_parent_multiplicity,
               coalesce(max(parent_rows),0) AS max_matched_parent_multiplicity,
               coalesce(sum(child_rows*parent_rows),0) AS inner_join_rows,
               coalesce(sum(child_rows*greatest(parent_rows,1)),0) AS left_join_nonnull_rows
        FROM j"""


def _execute_with_timeout(con: duckdb.DuckDBPyConnection, sql: str, timeout_seconds: float):
    if timeout_seconds <= 0:
        return con.execute(sql)
    lock = threading.Lock()
    done = False
    timed_out = False

    def _abort() -> None:
        nonlocal timed_out
        with lock:
            if done:
                return
            timed_out = True
            try:
                con.interrupt()
            except Exception:
                pass

    timer = threading.Timer(timeout_seconds, _abort)
    timer.daemon = True
    timer.start()
    try:
        return con.execute(sql)
    except duckdb.InterruptException as exc:
        with lock:
            was_timed_out = timed_out
        if was_timed_out:
            raise TimeoutError(f"Query exceeded {timeout_seconds:.1f}s timeout") from exc
        raise
    finally:
        with lock:
            done = True
        timer.cancel()


@dataclass(frozen=True)
class ReadFailure:
    status: str
    reason: str


@dataclass(frozen=True)
class Projection:
    name: str
    filters: tuple[ChildFilter, ...]
    parquet_path: Path | None = None

    @property
    def sql(self) -> str:
        if self.parquet_path is not None:
            return f"SELECT * FROM read_parquet({_literal(str(self.parquet_path))})"
        return f"SELECT * FROM {self.name}"

    def count_column(self, conditions: ChildFilter) -> str:
        return f"n{self.filters.index(conditions)}"


class KeyCache:
    """Lazy, run-local distinct-key tables; drop each one after its final consumer."""

    def __init__(self, con: duckdb.DuckDBPyConnection, joins: Sequence[table_joins.Join],
                 url_of: Callable[[str], list[str]], *,
                 child_limits: dict[str, int] | None = None,
                 range_pruned_joins: set[str] | None = None,
                 timeout_seconds: float = 0.0,
                 deadline: float | None = None,
                 spill_dir: Path | None = None):
        self.con = con
        self.urls = cache(url_of)
        self.timeout_seconds = timeout_seconds
        self.deadline = deadline
        self.spill_dir = spill_dir
        self.child_limits = child_limits or {}
        self.range_pruned_joins = range_pruned_joins or set()
        filters: dict[Key, dict[ChildFilter, None]] = {}
        self.remaining: Counter[Key] = Counter()
        for join in joins:
            child, parent = _keys(join, child_limit=self.child_limits.get(join.name, 0))
            self.remaining[child] += 1
            filters.setdefault(child, {})[join.child_filter] = None
            if join.name not in self.range_pruned_joins:
                self.remaining[parent] += 1
                filters.setdefault(parent, {})[()] = None
        self.projections = {
            key: Projection(f"temp.main._join_keys_{i}", tuple(scopes))
            for i, (key, scopes) in enumerate(filters.items())
        }
        self.loaded: set[Key] = set()
        self.failures: dict[Key, ReadFailure] = {}
        self.absent: dict[str, ReadFailure] = {}
        self.scan_seconds: dict[Key, float] = {}

    def effective_timeout(self) -> float:
        """Clamp per-query timeout to the overall run deadline, raising TimeoutError if expired."""
        if self.deadline is not None:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Run exceeded max runtime budget")
            if self.timeout_seconds <= 0 or remaining < self.timeout_seconds:
                return remaining
        return self.timeout_seconds

    def prefetch(self, workers: int, *, deadline: float | None = None,
                 stats: dict[str, tuple[int, int]] | None = None) -> None:
        """Scan independent projections concurrently into local spill Parquet files.

        Projections are grouped by table and scheduled largest-first onto persistent
        per-worker DuckDB connections so HTTP keep-alive and Parquet metadata caches
        stay warm without hammering the same file from multiple workers at once.
        """
        spill_dir = self.spill_dir
        if workers <= 1 or spill_dir is None or not self.projections:
            return
        eff_deadline = deadline if deadline is not None else self.deadline
        # HTTP Parquet range reads are network-latency bound, not CPU bound; keep
        # enough per-worker HTTP threads to read multi-hundred-row-group files quickly.
        per_worker_threads = max(8, 32 // max(1, workers))
        bounded_retries = self.timeout_seconds > 0 or eff_deadline is not None

        by_table: dict[str, list[tuple[int, Key, Projection]]] = {}
        for i, (key, proj) in enumerate(self.projections.items()):
            by_table.setdefault(key[0], []).append((i, key, proj))
        table_groups = sorted(
            by_table.items(),
            key=lambda kv: ((stats.get(kv[0], (0, 0))[1] if stats else 0), len(kv[1])),
            reverse=True,
        )

        work_queue: Queue[tuple[str, list[tuple[int, Key, Projection]]]] = Queue()
        for group in table_groups:
            work_queue.put(group)

        outcomes: list[tuple[Key, Path | ReadFailure, float]] = []
        outcomes_lock = threading.Lock()

        def _open_worker_con() -> duckdb.DuckDBPyConnection:
            wcon = connect(threads=per_worker_threads, bounded_retries=bounded_retries)
            wcon.execute("SET temp_directory = ?", [str(spill_dir)])
            wcon.execute("SET memory_limit = '2GB'; SET preserve_insertion_order = false")
            return wcon

        def _worker() -> None:
            wcon = _open_worker_con()
            try:
                while True:
                    try:
                        table, items = work_queue.get_nowait()
                    except Empty:
                        return
                    table_absent: ReadFailure | None = None
                    for idx, key, proj in items:
                        if table_absent is not None:
                            with outcomes_lock:
                                outcomes.append((key, table_absent, 0.0))
                            continue
                        t0 = time.monotonic()
                        if eff_deadline is not None and t0 >= eff_deadline:
                            with outcomes_lock:
                                outcomes.append((key, ReadFailure("TIMEOUT", "Run exceeded max runtime budget before scan"), 0.0))
                            continue
                        remaining_budget = (eff_deadline - t0) if eff_deadline is not None else 0.0
                        eff_timeout = self.timeout_seconds
                        if remaining_budget > 0 and (eff_timeout <= 0 or remaining_budget < eff_timeout):
                            eff_timeout = remaining_budget
                        out_path = spill_dir / f"_join_proj_{idx}.parquet"
                        sql = _grouped(key, self.urls(table), proj.filters)
                        try:
                            _execute_with_timeout(
                                wcon,
                                f"COPY ({sql}) TO {_literal(str(out_path))} (FORMAT PARQUET)",
                                eff_timeout,
                            )
                            result_item: tuple[Key, Path | ReadFailure, float] = (key, out_path, time.monotonic() - t0)
                        except TimeoutError as exc:
                            out_path.unlink(missing_ok=True)
                            result_item = (key, ReadFailure("TIMEOUT", str(exc)), time.monotonic() - t0)
                            # Reset interrupted connection before scanning the next table.
                            try:
                                wcon.close()
                            except Exception:
                                pass
                            wcon = _open_worker_con()
                        except duckdb.HTTPException as exc:
                            out_path.unlink(missing_ok=True)
                            if exc.status_code == 404:
                                table_absent = ReadFailure("NOT_PUBLISHED", "HTTP 404")
                                result_item = (key, table_absent, time.monotonic() - t0)
                            else:
                                result_item = (key, ReadFailure("UNREACHABLE", str(exc)), time.monotonic() - t0)
                        except duckdb.Error as exc:
                            out_path.unlink(missing_ok=True)
                            result_item = (key, ReadFailure("UNREACHABLE", str(exc)), time.monotonic() - t0)
                        with outcomes_lock:
                            outcomes.append(result_item)
            finally:
                try:
                    wcon.close()
                except Exception:
                    pass

        worker_count = min(workers, len(table_groups))
        threads_list = [threading.Thread(target=_worker, daemon=True) for _ in range(worker_count)]
        for thread in threads_list:
            thread.start()
        for thread in threads_list:
            thread.join()

        for key, outcome, elapsed in outcomes:
            self.scan_seconds[key] = elapsed
            if isinstance(outcome, ReadFailure):
                if outcome.status == "NOT_PUBLISHED":
                    self.absent[key[0]] = outcome
                else:
                    self.failures[key] = outcome
            else:
                proj = self.projections[key]
                self.projections[key] = Projection(proj.name, proj.filters, parquet_path=outcome)
                self.loaded.add(key)

    def get(self, key: Key) -> Projection | ReadFailure:
        table = key[0]
        projection = self.projections[key]
        if table in self.absent:
            return self.absent[table]
        if key in self.failures:
            return self.failures[key]
        if key not in self.loaded:
            t0 = time.monotonic()
            sql = _grouped(key, self.urls(table), projection.filters)
            try:
                _execute_with_timeout(
                    self.con,
                    f"CREATE TEMP TABLE {projection.name} AS {sql}",
                    self.effective_timeout(),
                )
            except TimeoutError as exc:
                self.failures[key] = ReadFailure("TIMEOUT", str(exc))
                self.scan_seconds[key] = time.monotonic() - t0
                return self.failures[key]
            except duckdb.HTTPException as exc:
                self.scan_seconds[key] = time.monotonic() - t0
                if exc.status_code == 404:
                    failure = ReadFailure("NOT_PUBLISHED", "HTTP 404")
                    self.absent[table] = failure
                    return failure
                self.failures[key] = ReadFailure("UNREACHABLE", str(exc))
                return self.failures[key]
            except (duckdb.IOException, duckdb.BinderException) as exc:
                self.scan_seconds[key] = time.monotonic() - t0
                self.failures[key] = ReadFailure("UNREACHABLE", str(exc))
                return self.failures[key]
            self.scan_seconds[key] = time.monotonic() - t0
            self.loaded.add(key)
        return projection

    def drop(self, key: Key) -> None:
        if key in self.loaded:
            proj = self.projections[key]
            if proj.parquet_path is not None:
                proj.parquet_path.unlink(missing_ok=True)
            else:
                self.con.execute(f"DROP TABLE {proj.name}")
            self.loaded.remove(key)

    def release(self, key: Key) -> None:
        if key not in self.remaining:
            return
        self.remaining[key] -= 1
        if self.remaining[key] == 0:
            self.drop(key)


def _unreadable(join: table_joins.Join, failure: ReadFailure, side: str, table: str, pending: bool) -> dict:
    reason = f"{side} table {table}: {failure.reason}"
    if pending:
        reason += "; live join qualification remains pending"
    scope = (
        "input_not_published" if failure.status == "NOT_PUBLISHED"
        else "input_timeout" if failure.status == "TIMEOUT"
        else "input_unreachable"
    )
    return {**_declaration(join), "status": failure.status, "keys": None, "missing": None,
            "resolved_pct": None, "examples": [],
            "scope": scope,
            "reason": reason, "qualification_pending": pending}


def _can_range_prune_parent(join: table_joins.Join) -> bool:
    """Range pushdown on column 0 requires identity transforms on both child and parent column 0."""
    if not join.child_columns or not join.parent_columns:
        return False
    ctf = _norm_transforms(join.child_transforms)
    ptf = _norm_transforms(join.parent_transforms)
    return (not ctf or ctf[0] == "identity") and (not ptf or ptf[0] == "identity")


def _measure(keys: KeyCache, join: table_joins.Join, selected: dict[str, list[str]] | None, *,
             child_unpublished_allowed: bool, parent_unpublished_allowed: bool,
             child_limit: int = 0, range_prune_parent: bool = False,
             stats: dict[str, tuple[int, int]] | None = None,
             include_timing: bool = False) -> dict:
    t0 = time.monotonic()
    child_key, parent_key = _keys(join, child_limit=child_limit)
    child_urls, parent_urls = keys.urls(child_key[0]), keys.urls(parent_key[0])
    common: dict = {"child_urls": child_urls, "parent_urls": parent_urls,
                    "expected_cardinality": join.expected_cardinality}
    if join.child_filter:
        common["child_filter"] = dict(join.child_filter)
    if join.has_normalization:
        common["normalization"] = table_joins.record(join)["normalization"]

    child = keys.get(child_key)
    range_bounds: tuple[str, object, object] | None = None
    parent_probe_key: Key | None = None
    parent: Projection | ReadFailure | None = None
    parent_sql_override: str | None = None

    if not range_prune_parent:
        parent = keys.get(parent_key)
    elif isinstance(child, ReadFailure):
        # Even when child failed, probe parent metadata/schema so a hard parent failure is never masked.
        probe_key: Key = (parent_key[0], parent_key[1], parent_key[2], 1, ())
        try:
            _execute_with_timeout(
                keys.con,
                f"SELECT * FROM ({_grouped(probe_key, parent_urls, [()])}) LIMIT 0",
                keys.effective_timeout(),
            )
            parent = Projection("temp.main._unused", ((),))
        except TimeoutError as exc:
            parent = ReadFailure("TIMEOUT", str(exc))
        except duckdb.HTTPException as exc:
            parent = ReadFailure("NOT_PUBLISHED", "HTTP 404") if exc.status_code == 404 else ReadFailure("UNREACHABLE", str(exc))
        except (duckdb.IOException, duckdb.BinderException) as exc:
            parent = ReadFailure("UNREACHABLE", str(exc))

    if isinstance(child, ReadFailure) or isinstance(parent, ReadFailure):
        failures = []
        failed_scan_s = 0.0
        for side, key, source, allowed in (("child", child_key, child, child_unpublished_allowed),
                                           ("parent", parent_key, parent, parent_unpublished_allowed)):
            if isinstance(source, ReadFailure):
                pending = (source.status == "NOT_PUBLISHED" and allowed
                           and selected is not None and key[0] not in selected)
                failures.append(_unreadable(join, source, side, key[0], pending))
                failed_scan_s += keys.scan_seconds.get(key, 0.0)
        # A pending 404 must never mask a hard failure on the other side.
        out = {**min(failures, key=lambda result: result["qualification_pending"]), **common}
        if include_timing:
            out["elapsed_seconds"] = round(time.monotonic() - t0 + failed_scan_s, 3)
        return out

    if range_prune_parent:
        ccol = child.count_column(join.child_filter)
        bounds = keys.con.execute(
            f"SELECT min(k0), max(k0), typeof(min(k0)) FROM ({child.sql}) WHERE {ccol} > 0 AND k0 IS NOT NULL"
        ).fetchone()
        if bounds is not None and bounds[0] is not None and bounds[1] is not None:
            child_type = str(bounds[2]) if bounds[2] is not None else None
            pcol0 = parent_key[1][0]
            try:
                pdesc = _execute_with_timeout(
                    keys.con,
                    f"DESCRIBE SELECT {_quote(pcol0)} FROM {publication.parquet_scan(parent_urls)} LIMIT 0",
                    keys.effective_timeout(),
                ).fetchone()
            except TimeoutError as exc:
                out = {**_unreadable(join, ReadFailure("TIMEOUT", str(exc)), "parent", parent_key[0], False), **common}
                if include_timing:
                    out["elapsed_seconds"] = round(time.monotonic() - t0, 3)
                return out
            except duckdb.HTTPException as exc:
                failure = ReadFailure("NOT_PUBLISHED", "HTTP 404") if exc.status_code == 404 else ReadFailure("UNREACHABLE", str(exc))
                pending = (failure.status == "NOT_PUBLISHED" and parent_unpublished_allowed
                           and selected is not None and parent_key[0] not in selected)
                out = {**_unreadable(join, failure, "parent", parent_key[0], pending), **common}
                if include_timing:
                    out["elapsed_seconds"] = round(time.monotonic() - t0, 3)
                return out
            except (duckdb.IOException, duckdb.BinderException) as exc:
                out = {**_unreadable(join, ReadFailure("UNREACHABLE", str(exc)), "parent", parent_key[0], False), **common}
                if include_timing:
                    out["elapsed_seconds"] = round(time.monotonic() - t0, 3)
                return out

            parent_type = str(pdesc[1]) if pdesc is not None and len(pdesc) > 1 else None
            use_range = _range_types_compatible(child_type, parent_type)
            if use_range:
                try:
                    _sql_scalar(bounds[0])
                    _sql_scalar(bounds[1])
                except ValueError:
                    use_range = False
            if use_range:
                range_bounds = (pcol0, bounds[0], bounds[1])
                parent_sql_override = _grouped(parent_key, parent_urls, [()], range_bounds=range_bounds)
            else:
                # Incompatible or non-finite ordering types: fall back to exact unpruned parent scan.
                parent_sql_override = _grouped(parent_key, parent_urls, [()])
        else:
            parent_probe_key = (parent_key[0], parent_key[1], parent_key[2], 1, ())
            parent_sql_override = _grouped(parent_probe_key, parent_urls, [()])

    try:
        if parent_sql_override is not None:
            query = _join_sql(child_key, child.sql, parent_sql_override, child.count_column(join.child_filter), "n0")
        else:
            assert parent is not None
            query = _join_sql(child_key, child.sql, parent.sql,
                              child.count_column(join.child_filter), parent.count_column(()))
        row = _execute_with_timeout(keys.con, query, keys.effective_timeout()).fetchone()
    except TimeoutError as exc:
        out = {**_unreadable(join, ReadFailure("TIMEOUT", str(exc)), "parent", parent_key[0], False), **common}
        if include_timing:
            out["elapsed_seconds"] = round(time.monotonic() - t0, 3)
        return out
    except duckdb.HTTPException as exc:
        failure = ReadFailure("NOT_PUBLISHED", "HTTP 404") if exc.status_code == 404 else ReadFailure("UNREACHABLE", str(exc))
        pending = (failure.status == "NOT_PUBLISHED" and parent_unpublished_allowed
                   and selected is not None and parent_key[0] not in selected)
        out = {**_unreadable(join, failure, "parent", parent_key[0], pending), **common}
        if include_timing:
            out["elapsed_seconds"] = round(time.monotonic() - t0, 3)
        return out
    except (duckdb.IOException, duckdb.BinderException) as exc:
        out = {**_unreadable(join, ReadFailure("UNREACHABLE", str(exc)), "parent", parent_key[0], False), **common}
        if include_timing:
            out["elapsed_seconds"] = round(time.monotonic() - t0, 3)
        return out

    assert row is not None
    bounded = child_limit > 0
    result = verdict(join, row[0], row[1], row[2] or [], bounded=bounded)
    result.update(zip(_METRICS, row[3:], strict=True))
    # The receipt replays from the recorded URLs, independent of the run's temp tables.
    replay_parent_key = parent_probe_key if parent_probe_key is not None else parent_key
    sql = _join_sql(
        child_key,
        _grouped(child_key, child_urls, [join.child_filter]),
        _grouped(replay_parent_key, parent_urls, [()], range_bounds=range_bounds),
        "n0", "n0",
    )
    scope = (
        "bounded_empty_child_parent_probe" if parent_probe_key is not None
        else "bounded_child_range_pruned" if (bounded and range_bounds is not None)
        else "bounded_parent_range_pruned" if range_bounds is not None
        else "bounded_child_sample" if bounded
        else "full_selected_inputs"
    )
    result.update(common, scope=scope, sql=sql)
    if bounded or range_bounds is not None or parent_probe_key is not None:
        result["bounded"] = True
        if bounded:
            result["bounded_rows"] = child_limit
            if stats and child_key[0] in stats:
                result["child_total_rows"] = stats[child_key[0]][0]
    if join.expected_cardinality == "one" and result["max_parent_multiplicity"] > 1:
        result["status"] = "MULTIPLICITY"
    if include_timing:
        result["elapsed_seconds"] = round(time.monotonic() - t0 + keys.scan_seconds.get(child_key, 0.0), 3)
    return result


def measure(con: duckdb.DuckDBPyConnection, join: table_joins.Join, url_of: Callable[[str], list[str]],
            *, allow_unpublished: bool = False) -> dict:
    """Measure one join, preserving parent multiplicity and raw-row amplification."""
    return check(con, [join], url_of, unpublished_new=frozenset((join.name,)) if allow_unpublished else frozenset())[0]


def _declaration(join: table_joins.Join) -> dict:
    return {"join": join.name, "kind": join.kind, "floor_pct": join.floor_pct,
            "baseline_keys": join.baseline_keys, "baseline_missing": join.baseline_missing}


def verdict(join: table_joins.Join, keys: int, missing: int, examples: Sequence[str] = (),
            *, bounded: bool = False) -> dict:
    floor = join.floor_pct
    pct = None if not keys else 100 * (keys - missing) / keys
    if not keys:
        status = "EMPTY" if floor is None else "EMPTIED"
    elif floor is None:
        status = "UNBASELINED"
    elif pct is not None and pct >= floor:
        status = "OK"
    elif bounded and join.kind in ("scope", "design"):
        # A prefix sample of a giant scope/design child can skew moderately from the global baseline
        # rate, so enforce a conservative 50% relative floor plus non-zero overlap whenever the
        # baseline had matches; catastrophic drops fail closed as BELOW. Complete joins stay strict.
        had_matches = join.baseline_keys > join.baseline_missing
        conservative_floor = floor * 0.5
        status = "BELOW" if ((had_matches and missing >= keys) or (pct is not None and pct < conservative_floor)) else "OK"
    else:
        status = "LAG" if missing <= join.admitted_missing(keys) + join.lag_allowance(keys) else "BELOW"
    return {**_declaration(join), "status": status, "keys": keys, "missing": missing,
            "resolved_pct": None if pct is None else round(pct, 4), "examples": list(examples)}


def check(con: duckdb.DuckDBPyConnection, joins: Iterable[table_joins.Join],
          url_of: Callable[[str], list[str]], *, unpublished_new: frozenset[str] = frozenset(),
          on_result: Callable[[dict], None] | None = None,
          bounded_rows: int = 0,
          bounded_threshold_rows: int = DEFAULT_BOUNDED_THRESHOLD_ROWS,
          bounded_threshold_bytes: int = DEFAULT_BOUNDED_THRESHOLD_BYTES,
          workers: int = 1,
          join_timeout_seconds: float = 0.0,
          max_runtime_seconds: float = 0.0,
          spill_dir: Path | None = None,
          include_timing: bool = False) -> list[dict]:
    declarations = list(joins)
    selected = url_of.selected if isinstance(url_of, TableURLs) else None
    stats = url_of.stats if isinstance(url_of, TableURLs) else None

    child_limits: dict[str, int] = {}
    range_pruned_joins: set[str] = set()
    if bounded_rows > 0:
        for join in declarations:
            child_table = join.measured_via or join.child
            if _is_large_table(child_table, stats, bounded_threshold_rows, bounded_threshold_bytes,
                               min_rows=bounded_rows):
                child_limits[join.name] = bounded_rows
        # Range-prune giant parents when either:
        # 1. the parent itself is massive (>= 1 GB) and supports exact range pushdown, OR
        # 2. both child and parent exceed bounded thresholds and no non-bounded join needs that full parent.
        massive_parent_bytes = max(1_000_000_000, bounded_threshold_bytes * 10)
        full_parents_needed: set[Key] = set()
        for join in declarations:
            _, pkey = _keys(join)
            is_massive_parent = _is_large_table(join.parent, stats, 0, massive_parent_bytes)
            if join.name not in child_limits and not (is_massive_parent and _can_range_prune_parent(join)):
                full_parents_needed.add(pkey)
        for join in declarations:
            if not _can_range_prune_parent(join):
                continue
            _, pkey = _keys(join)
            if pkey in full_parents_needed:
                continue
            is_massive_parent = _is_large_table(join.parent, stats, 0, massive_parent_bytes)
            is_large_parent = _is_large_table(join.parent, stats, bounded_threshold_rows, bounded_threshold_bytes)
            if is_massive_parent or (join.name in child_limits and is_large_parent):
                range_pruned_joins.add(join.name)

    deadline = (time.monotonic() + max_runtime_seconds) if max_runtime_seconds > 0 else None
    keys = KeyCache(
        con, declarations, url_of,
        child_limits=child_limits,
        range_pruned_joins=range_pruned_joins,
        timeout_seconds=join_timeout_seconds,
        deadline=deadline,
        spill_dir=spill_dir,
    )
    results = []
    try:
        if workers > 1 and spill_dir is not None:
            keys.prefetch(workers, deadline=deadline, stats=stats)
        for join in declarations:
            if deadline is not None and time.monotonic() >= deadline:
                result = {
                    **_unreadable(join, ReadFailure("TIMEOUT", f"Run exceeded {max_runtime_seconds:.0f}s budget"),
                                  "child", join.measured_via or join.child, False),
                    "child_urls": keys.urls(join.measured_via or join.child),
                    "parent_urls": keys.urls(join.parent),
                    "expected_cardinality": join.expected_cardinality,
                    "elapsed_seconds": 0.0,
                }
                results.append(result)
                if on_result is not None:
                    on_result(result)
                continue
            parent_unpublished_allowed = (join.name in unpublished_new and join.kind == "unmeasured"
                                          and join.baseline_keys == join.baseline_missing == 0)
            # An empty declaration applies to the child's keys, not the availability of its parent.
            child_unpublished_allowed = join.kind == "empty" or parent_unpublished_allowed
            climit = child_limits.get(join.name, 0)
            rprune = join.name in range_pruned_joins
            result = _measure(
                keys, join, selected,
                child_unpublished_allowed=child_unpublished_allowed,
                parent_unpublished_allowed=parent_unpublished_allowed,
                child_limit=climit,
                range_prune_parent=rprune,
                stats=stats,
                include_timing=include_timing,
            )
            results.append(result)
            child_key, parent_key = _keys(join, child_limit=climit)
            keys.release(child_key)
            if not rprune:
                keys.release(parent_key)
            if on_result is not None:
                on_result(result)
    finally:
        for key in tuple(keys.loaded):
            keys.drop(key)
    return results


def record_baselines(joins: Sequence[table_joins.Join], results: Sequence[dict], receipt: Path,
                     measured_on: str, path: Path) -> None:
    """Record each measurement as its join's baseline, replacing one recorded under the same name.

    An ``unmeasured`` join becomes ``complete`` when every key resolves and ``scope``
    otherwise; other kinds keep their declaration. A join with no key, or with more
    parent rows than its declared cardinality admits, has no baseline to record.
    """
    record = json.loads(path.read_text())
    entries = {entry["join"]: entry for entry in record["results"]}
    for join, result in zip(joins, results, strict=True):
        if result["status"] in ("EMPTY", "EMPTIED", "MULTIPLICITY", "NOT_PUBLISHED", "UNREACHABLE", "TIMEOUT"):
            raise ValueError(f"{join.name}: {result['status']} has no baseline to record")
        if result.get("scope") != "full_selected_inputs":
            raise ValueError(f"{join.name}: cannot record baseline from bounded scope {result.get('scope')!r}")
        kind = join.kind if join.kind != "unmeasured" else ("scope" if result["missing"] else "complete")
        entries[join.name] = {
            **{key: value for key, value in result.items() if key not in _DECLARATION_FIELDS},
            "kind": kind, "measured_on": measured_on, "receipt": receipt.resolve().relative_to(REPO_ROOT).as_posix(),
            "measured_expected_cardinality": "one" if result["max_parent_multiplicity"] <= 1 else "many",
        }
    record["results"] = list(entries.values())
    path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n")


def _line(result: dict) -> str:
    elapsed = f" [{result['elapsed_seconds']:.2f}s]" if "elapsed_seconds" in result else ""
    if result["status"] in ("NOT_PUBLISHED", "UNREACHABLE", "TIMEOUT"):
        return f"{result['status']:<11} {result['join']}  {result['reason']}{elapsed}"
    pct = "n/a" if result["resolved_pct"] is None else f"{result['resolved_pct']:.4f}%"
    floor = "none" if result["floor_pct"] is None else f"{result['floor_pct']:.4f}%"
    scope_tag = f" [{result['scope']}]" if result.get("bounded") else ""
    detail = f"  e.g. {result['examples']}" if result["examples"] else ""
    return (f"{result['status']:<11} {result['join']}  {pct} (floor {floor}, {result['kind']}){scope_tag}  "
            f"keys={result['keys']:,} missing={result['missing']:,}{detail}{elapsed}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", type=Path, default=output_ledger.LEDGER)
    parser.add_argument("--index-url", help="Public base URL to check instead of the ledger's stated destination")
    parser.add_argument("--receipt", type=Path, help="Write every measurement to this JSON file")
    parser.add_argument("--changed-since", help="Check only declarations added or changed since this full Git commit SHA")
    parser.add_argument("--allow-unpublished-new", action="store_true",
                        help="With --changed-since, report absent inputs to eligible new unmeasured joins as NOT_PUBLISHED; "
                             "does not qualify live joins or waive missing previously declared/selected tables")
    parser.add_argument("--aggregate", action="append", help="Run this named aggregate check instead of join checks; repeatable")
    parser.add_argument("--timeout-seconds", type=float, default=90, help="Aggregate query timeout, at most 90 seconds")
    parser.add_argument("--record", action="append", metavar="JOIN",
                        help="Measure this declared join (its full name) and record the result as its baseline in "
                             "join_measurements.json, citing --receipt; repeatable")
    parser.add_argument("--bounded-rows", type=int, default=0,
                        help="When > 0, deterministically cap scans of giant child tables (above thresholds) to N rows "
                             "and apply Parquet min/max range pushdown when the parent is also giant")
    parser.add_argument("--bounded-threshold-rows", type=int, default=DEFAULT_BOUNDED_THRESHOLD_ROWS,
                        help="Row count above which a table uses --bounded-rows (default: 2,000,000)")
    parser.add_argument("--bounded-threshold-bytes", type=int, default=DEFAULT_BOUNDED_THRESHOLD_BYTES,
                        help="Byte size above which a table uses --bounded-rows (default: 100,000,000)")
    parser.add_argument("--workers", type=int, default=1,
                        help="Concurrent projection prefetch workers (default: 1; use 4 in CI)")
    parser.add_argument("--join-timeout-seconds", type=float, default=0.0,
                        help="Per-scan / per-join timeout in seconds (0 disables)")
    parser.add_argument("--max-runtime-seconds", type=float, default=0.0,
                        help="Fail-closed total run wall-clock budget in seconds (0 disables)")
    args = parser.parse_args(argv)
    if args.allow_unpublished_new and not args.changed_since:
        parser.error("--allow-unpublished-new requires --changed-since")
    if args.changed_since and args.aggregate:
        parser.error("--changed-since selects joins and cannot be used with --aggregate")
    if args.record and args.bounded_rows > 0:
        parser.error("--record requires full scans and cannot be combined with --bounded-rows")
    if args.record and (args.changed_since or args.aggregate or not args.receipt
                        or not args.receipt.resolve().is_relative_to(REPO_ROOT)):
        parser.error("--record needs a --receipt inside the repository it cites and cannot be combined with "
                     "--changed-since or --aggregate")
    joins, removed = list(table_joins.JOINS), []
    unpublished_new = frozenset()
    if args.record:
        declared = {join.name: join for join in joins}
        if unknown := [name for name in args.record if name not in declared]:
            parser.error(f"Not a declared join: {unknown[0]}")
        joins = [declared[name] for name in dict.fromkeys(args.record)]
    if args.changed_since:
        try:
            previous = previous_record(args.changed_since)
            joins, removed = changed_joins(joins, previous)
            if args.allow_unpublished_new:
                before_names = {f"{r['child']}.{'+'.join(r['child_columns'])} -> "
                                f"{r['parent']}.{'+'.join(r['parent_columns'])}" for r in previous["joins"]}
                before_children = {name for r in previous["joins"] for name in (r["child"], r.get("measured_via")) if name}
                unpublished_new = frozenset(join.name for join in joins if join.name not in before_names
                                            and (join.measured_via or join.child) not in before_children)
        except (ValueError, OSError) as exc:
            print(f"Cannot select changed joins: {exc}", file=sys.stderr)
            return 2
        print(f"Selected {len(joins)} added or changed joins against {args.changed_since}")
        for name in removed:
            print(f"REMOVED     {name}")
        if not joins:
            if args.receipt:
                args.receipt.write_text(json.dumps({"changed_since": args.changed_since, "selected": [],
                                                    "removed": removed, "results": []}, indent=2) + "\n")
            print("No added or changed join declarations; no public data reads needed.")
            return 0
    if not args.record and not args.changed_since:
        unpublished_new = frozenset(join.name for join in joins if join.kind == "unmeasured")
    if args.index_url:
        base, source = args.index_url.rstrip("/"), "an explicit --index-url, not the ledger's destination"
    else:
        try:
            base = output_ledger.ledger_destination(args.ledger.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            print(f"Cannot name the publisher to check: {exc}", file=sys.stderr)
            return 2
        source = "the ledger's stated destination"
    if args.aggregate:
        from spicy_regs.aggregate_checks import check_public
        try:
            with connect() as con:
                receipt = check_public(con, base, args.aggregate, timeout_seconds=args.timeout_seconds)
        except (httpx.HTTPError, duckdb.Error, publication.PublicationError, ValueError) as exc:
            print(f"Aggregate selection failed: {exc}", file=sys.stderr)
            return EXIT_UNREACHABLE
        if args.receipt:
            args.receipt.write_text(json.dumps(receipt, indent=2) + "\n")
        for result in receipt["results"]:
            print(f"{result['status']:<14} {result['check']}: {result['reason']}")
        if any(r["status"] == "MISMATCH" for r in receipt["results"]):
            return 1
        return 0 if all(r["status"] in ("OK", "EMPTY") for r in receipt["results"]) else EXIT_UNREACHABLE
    mode_desc = (f"bounded_rows={args.bounded_rows:,} workers={args.workers}"
                 if args.bounded_rows > 0 else f"full workers={args.workers}")
    print(f"Checking {len(joins)} declared joins against {base} ({source}); baseline {table_joins.BASELINE_DATE} ({mode_desc})")
    t_run = time.monotonic()
    bounded_retries = args.join_timeout_seconds > 0 or args.max_runtime_seconds > 0
    try:
        with (TemporaryDirectory(prefix="spicy-regs-join-") as spill,
              (connect(bounded_retries=True) if bounded_retries else connect()) as con):
            con.execute("SET temp_directory = ?", [spill])
            con.execute("SET memory_limit = '3GB'; SET preserve_insertion_order = false")
            extra_kwargs: dict = {}
            if (args.bounded_rows > 0 or args.workers > 1
                    or args.join_timeout_seconds > 0 or args.max_runtime_seconds > 0):
                extra_kwargs = {
                    "bounded_rows": args.bounded_rows,
                    "bounded_threshold_rows": args.bounded_threshold_rows,
                    "bounded_threshold_bytes": args.bounded_threshold_bytes,
                    "workers": args.workers,
                    "join_timeout_seconds": args.join_timeout_seconds,
                    "max_runtime_seconds": args.max_runtime_seconds,
                    "spill_dir": Path(spill),
                    "include_timing": True,
                }
            results = check(con, joins, table_urls(base), unpublished_new=unpublished_new,
                            on_result=lambda result: print(_line(result), flush=True),
                            **extra_kwargs)
    except (httpx.HTTPError, duckdb.Error, publication.PublicationError) as exc:
        if args.receipt:
            args.receipt.write_text(json.dumps({"base": base, "changed_since": args.changed_since,
                                                "selected": [join.name for join in joins], "removed": removed,
                                                "error": str(exc), "status": "UNREACHABLE"}, indent=2) + "\n")
        print(f"Live tables could not be read; joins were NOT checked: {exc}", file=sys.stderr)
        return EXIT_UNREACHABLE
    total_elapsed = round(time.monotonic() - t_run, 2)
    bounded_count = sum(1 for r in results if r.get("bounded"))
    if args.receipt:
        args.receipt.write_text(json.dumps({
            "base": base,
            "changed_since": args.changed_since,
            "mode": "bounded" if args.bounded_rows > 0 else "full",
            "bounded_rows": args.bounded_rows,
            "workers": args.workers,
            "elapsed_seconds": total_elapsed,
            "bounded_joins": bounded_count,
            "full_joins": len(results) - bounded_count,
            "selected": [join.name for join in joins],
            "removed": removed,
            "results": results,
        }, indent=1) + "\n")
    if args.record:
        try:
            record_baselines(joins, results, args.receipt, date.today().isoformat(), MEASUREMENTS)
        except ValueError as exc:
            print(f"Baselines NOT recorded: {exc}", file=sys.stderr)
            return 1
        print(f"Recorded {len(joins)} baselines in {MEASUREMENTS.relative_to(REPO_ROOT)}; "
              "run `spicy-regs-dict generate` to refresh table_joins.json")
        return 0
    failed = [result for result in results if result["status"] in FAILING]
    counts = {status: sum(r["status"] == status for r in results) for status in dict.fromkeys(r["status"] for r in results)}
    print(f"{' '.join(f'{status}={count}' for status, count in counts.items())}  "
          f"(full={len(results) - bounded_count}, bounded={bounded_count}, elapsed={total_elapsed:.1f}s)")
    slowest = sorted((r for r in results if "elapsed_seconds" in r),
                     key=lambda r: r["elapsed_seconds"], reverse=True)[:5]
    if slowest:
        print("Slowest joins: " + ", ".join(f"{r['join']} ({r['elapsed_seconds']:.1f}s)" for r in slowest))
    if any(result["status"] == "UNREACHABLE" or
           (result["status"] == "NOT_PUBLISHED" and not result["qualification_pending"]) for result in results):
        return EXIT_UNREACHABLE
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
