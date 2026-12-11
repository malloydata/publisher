#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["dlt==1.33.0", "pyarrow==26.0.1"]
# ///
"""Run a dlt source locally, check its Parquet against Credible's runner rules, and load it through Publisher.

    dlt_sync.py check <file.py>:<source> [--sync S] [--streams a,b] [--start V] [--end V]
    dlt_sync.py run   <file.py>:<source> [same] [--admin URL] [--catalog C]
    dlt_sync.py reset <sync> [--admin URL] [--catalog C]

The tool keeps no state: each stream's table and its newest load in Publisher are the only record.
The pure rules come first and need only the standard library; dlt and pyarrow load inside the adapters.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
import functools
import http.client
import importlib.util
import json
import math
import os
import re
import shutil
import sys
import tempfile
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

UTC = timezone.utc

RERUN_FIX = "fix the error above in the source, or run again if it was transient"
# Credible's runner: pins, destination, env, limits; references/contract.md states them.
PINS = {"dlt": "1.33.0", "pyarrow": "26.0.1"}
MIN_PYARROW_MAJOR = 19  # pa.json_ arrives in pyarrow 19
DLT_COLUMNS = frozenset({"_dlt_id", "_dlt_load_id"})
CONTRACT = {"data_type": "freeze"}
DLT_ENV = {
    "RUNTIME__DLTHUB_TELEMETRY": "false",
    "RUNTIME__LOG_LEVEL": "CRITICAL",  # the runner logs ERROR; here each failure is printed once, with its fix
    "EXTRACT__WORKERS": "1",
    "NORMALIZE__WORKERS": "1",
    "LOAD__WORKERS": "2",
    "LOAD__RAISE_ON_FAILED_JOBS": "true",  # env outranks the author's config.toml; false would let a refused file become a partial load
    "LOAD__DELETE_COMPLETED_JOBS": "true",
}
DESTINATION = {
    "batch_size": 0,
    "loader_file_format": "parquet",
    "naming_convention": "snake_case",
    "max_table_nesting": 0,
    "skip_dlt_columns_and_tables": True,
    "max_parallel_load_jobs": 2,
}
MAX_COLUMNS = 300
MAX_KEY_COLUMNS = 16
LOOKBACK = timedelta(hours=1)
FLOOR = datetime(2000, 1, 1, tzinfo=UTC)
GUARD_FLOOR = 100
IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
IDENTIFIER_TEXT = "lowercase letters, digits and underscores, at most 63"
ADD_MAP_EXAMPLE = "resource.add_map(lambda row: {**row, 'updated_at': datetime.fromisoformat(row['updated_at'])})"
SYNC_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
RESERVED_SYNCS = frozenset(
    {"main", "memory", "system", "temp", "information_schema", "pg_catalog", "materialized", "staging"}
)
INTEGER_TYPES = frozenset(
    {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"}
)

DEFAULT_ADMIN = "http://127.0.0.1:4050/api/v0"
DEFAULT_CATALOG = "dlt_sync"
STAGING_DIR = "dlt-sync-staging"  # a hyphen, so no schema (which DuckLake keeps at <dataPath>/<schema>/) can have this name
REWRITE_BATCH_ROWS = 65_536
RENAME_SAMPLE_ROWS = 1000
READ_TIMEOUT = 60
LOAD_TIMEOUT = 660  # above Publisher's 600 s admin.requestTimeoutMs, whose doc says the caller's timeout stays above it


class Refusal(Exception):
    """A rule the run breaks, with the fix; printed, and the run exits 1."""

    def __init__(self, message: str, fix: str | None = None) -> None:
        super().__init__(message)
        self.fix = fix


class ApiError(Exception):
    """Publisher answered with its error envelope; `reason` is machine-readable and `status` is the HTTP code."""

    def __init__(self, status: int, reason: str | None, message: str, detail: Any = None) -> None:
        super().__init__(message)
        self.status = status
        self.reason = reason
        self.detail = detail


class LostReply(Exception):
    """The request may or may not have reached Publisher."""


# ---------------------------------------------------------------------------- pure rules


def check_pins(dlt_version: str, pyarrow_version: str) -> list[str]:
    """Warnings for a version other than Credible's pin; a pyarrow below 19 has no JSON type, so it refuses."""
    if int(pyarrow_version.split(".")[0]) < MIN_PYARROW_MAJOR:
        raise Refusal(
            f"pyarrow {pyarrow_version} has no JSON type",
            f"use pyarrow=={PINS['pyarrow']} (`uv run` reads it from the script's header)",
        )
    found = {"dlt": dlt_version, "pyarrow": pyarrow_version}
    return [
        f"{name} {found[name]} is not Credible's pin {PINS[name]}: the output may differ from what Credible writes"
        for name in PINS
        if found[name] != PINS[name]
    ]


def parse_bound(text: str) -> datetime:
    """A range bound by its form, as Credible reads it: all digits are unix seconds, anything else ISO 8601 with an offset."""
    try:
        if re.fullmatch(r"\d+", text):
            return datetime.fromtimestamp(int(text), UTC)
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            raise ValueError("an ISO bound carries its offset")
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError, OSError):
        raise Refusal(
            f"{text!r} is not a bound", "give all digits (unix seconds) or ISO 8601 with an offset, like 2026-01-01T00:00:00Z"
        ) from None


def check_sync_name(sync: str, catalog: str) -> None:
    if not SYNC_IDENTIFIER.fullmatch(sync):
        raise Refusal(
            f"sync name {sync!r} is not a Credible sync name (lowercase letters, digits and underscores, starting with a letter, at most 63)",
            "name the dlt source with a valid name, or pass --sync",
        )
    if sync in RESERVED_SYNCS or sync == catalog:
        raise Refusal(f"sync name {sync!r} is reserved", "name the dlt source differently, or pass --sync")


@dataclass(frozen=True)
class Spec:
    stream: str
    mode: str
    key: tuple[str, ...]
    cursor: str | None


def spec_from_hints(table: Mapping[str, Any], normalize: Callable[[str], str], has_incremental: bool) -> Spec:
    """The stream's mode, key and cursor from its resource's table schema, under Credible's spec rules."""
    stream = normalize(table["name"])
    name = f"stream {stream}"
    mode = table.get("write_disposition")
    columns: Mapping[str, Mapping[str, Any]] = table.get("columns", {})
    if mode not in ("merge", "replace"):
        raise Refusal(
            f"{name}: write_disposition {mode!r} is not one Credible runs",
            "use write_disposition='merge' with a primary_key and an incremental cursor, or 'replace'",
        )
    if mode == "merge" and table.get("x-merge-strategy") in ("scd2", "insert-only"):
        raise Refusal(f"{name}: the {table['x-merge-strategy']} merge strategy is not one Credible runs", "use the delete-insert or upsert strategy")
    if any(column.get("merge_key") for column in columns.values()):
        raise Refusal(f"{name}: merge_key is not one Credible runs", "identify rows with primary_key")
    key = tuple(normalize(column) for column, hints in columns.items() if hints.get("primary_key"))
    cursors = [normalize(column) for column, hints in columns.items() if hints.get("incremental")]
    if has_incremental and not cursors:
        raise Refusal(
            f"{name}: the incremental's cursor is not a top-level column",
            "lift it into a top-level field in an add_map and point the incremental at that field",
        )
    cursor = cursors[0] if cursors else None
    if mode == "merge" and not (key and cursor):
        raise Refusal(
            f"{name}: a merge needs a primary_key and a dlt.sources.incremental cursor",
            "add both to the resource, or use write_disposition='replace'",
        )
    if mode == "replace" and cursor:
        raise Refusal(f"{name}: a replace takes no cursor", "remove the incremental, or use write_disposition='merge'")
    if len(key) > MAX_KEY_COLUMNS:
        raise Refusal(f"{name}: a key has at most {MAX_KEY_COLUMNS} columns, this one has {len(key)}", "shorten the primary_key")
    for identifier in (stream, *key, *([cursor] if cursor else [])):
        if not IDENTIFIER.fullmatch(identifier):
            raise Refusal(
                f"{name}: {identifier!r} is not a Credible identifier ({IDENTIFIER_TEXT})",
                "rename it in the source",
            )
    return Spec(stream, mode, key, cursor)


def declared_type_hints(table: Mapping[str, Any]) -> list[str]:
    """Columns the author gave a type: Credible's bare resource ignores the hint, so the type is inferred instead."""
    return [column for column, hints in table.get("columns", {}).items() if "data_type" in hints]


def renamed_fields(fields: Iterable[str], normalize: Callable[[str], str]) -> dict[str, str]:
    return {field_name: normalize(field_name) for field_name in fields if normalize(field_name) != field_name}


def cursor_kind(arrow_type: str) -> str:
    """The Credible cursor type of a staged column: a timestamp, or an integer read as unix seconds."""
    if arrow_type.startswith("timestamp"):
        return "timestamp"
    if re.fullmatch(r"u?int(8|16|32|64)", arrow_type):
        return "unix_seconds"
    raise Refusal(
        f"the cursor's values are {arrow_type}, not a datetime or an int",
        f"convert the cursor column in an add_map, like {ADD_MAP_EXAMPLE}",
    )


def check_columns(columns: Mapping[str, str], stored: Iterable[str], spec: Spec, limit: int = MAX_COLUMNS) -> None:
    """Rules on a run's staged columns (name to Arrow type), the cursor's type among them."""
    for name in columns:
        if not IDENTIFIER.fullmatch(name):
            raise Refusal(f"column {name!r} is not a Credible identifier ({IDENTIFIER_TEXT})", "rename the field in the source")
        if "__v_" in name:
            raise Refusal(
                f"column {name!r} is a variant: a field changed type within this run",
                "make the field one type in an add_map (dlt would otherwise split it into one column per type)",
            )
    total = len(set(stored) | set(columns))
    if total > limit:
        raise Refusal(
            f"stream {spec.stream} would have {total} columns, over the limit of {limit}",
            "drop fields in an add_map, or keep nested records in one JSON column",
        )
    if spec.cursor in columns:
        cursor_kind(columns[spec.cursor])


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime
    kind: str  # the cursor's Credible type: timestamp or unix_seconds
    why: str | None  # why the window starts at the floor


def commit_message(run: str, spec: Spec) -> str:
    return f"dlt-sync {run} {spec.stream}" + (f" cursor={spec.cursor}" if spec.mode == "merge" else "")


def message_cursor(message: str | None) -> str | None:
    found = re.fullmatch(r"dlt-sync \S+ \S+ cursor=(\S+)", message or "")
    return found.group(1) if found else None


def idempotency_key(run: str, spec: Spec) -> str:
    return f"{run}:{spec.stream}"


def parse_cursor_max(text: str, cursor_type: str | None) -> tuple[datetime, str]:
    """A load's cursorMax as an aware datetime, and its Credible cursor type, from the cursor column's DuckDB type."""
    if cursor_type in INTEGER_TYPES or (cursor_type is None and re.fullmatch(r"\d+", text)):
        return datetime.fromtimestamp(int(text), UTC), "unix_seconds"
    parsed = datetime.fromisoformat(text)
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC), "timestamp"


def bound_kind(start_flag: str | None, end_flag: str | None) -> str | None:
    """The cursor type the `--start`/`--end` bounds are written in, validating each; None when neither is given."""
    given = [text for text in (start_flag, end_flag) if text is not None]
    parsed = [parse_bound(text) for text in given]
    if len(parsed) == 2 and parsed[0] >= parsed[1]:
        raise Refusal(f"--start {start_flag} is not before --end {end_flag}", "give a --start earlier than --end")
    forms = {"unix_seconds" if re.fullmatch(r"\d+", text) else "timestamp" for text in given}
    if len(forms) > 1:
        raise Refusal("--start and --end are in different forms: one is unix seconds, the other ISO 8601", "give both as digits or both as ISO 8601")
    return next(iter(forms), None)


def settle_cursor_kind(bound: str | None, stored: str | None, initial_value: Any) -> str:
    """The cursor's type, first that applies: the form of the bounds, the stored load's type, an int initial_value, else a timestamp."""
    if bound and stored and bound != stored:
        words = {"unix_seconds": "unix seconds", "timestamp": "ISO 8601"}
        raise Refusal(
            f"the bounds are {words[bound]} but the stored load's cursor is {words[stored]}",
            f"give --start and --end as {'digits' if stored == 'unix_seconds' else 'ISO 8601 with an offset'}, or `reset` the sync to change the cursor's type",
        )
    if bound or stored:
        return bound or stored
    return "unix_seconds" if isinstance(initial_value, int) and not isinstance(initial_value, bool) else "timestamp"


def resolve_window(
    start_flag: str | None,
    end_flag: str | None,
    load: Mapping[str, Any] | None,
    cursor: str | None,
    absent: str,
    now: datetime,
    initial_value: Any = None,
) -> Window:
    """The cursor window: `--start`/`--end`, else the newest load's cursorMax minus the lookback, to now; and the cursor's type."""
    latest: datetime | None = None
    stored: str | None = None
    why: str | None
    if load is None:
        why = f"{absent}, so it starts at 2000-01-01"
    elif message_cursor(load.get("commitMessage")) != cursor:
        why = f"the newest load did not use cursor {cursor} ({load.get('commitMessage')!r}), so it starts at 2000-01-01"
    elif load.get("cursorMax") is None:
        why = "the newest load has no cursorMax, so it starts at 2000-01-01"
    else:
        why = None
        latest, stored = parse_cursor_max(load["cursorMax"], load.get("cursorType"))
    kind = settle_cursor_kind(bound_kind(start_flag, end_flag), stored, initial_value)
    end = parse_bound(end_flag) if end_flag else now
    if start_flag:
        start, why = parse_bound(start_flag), None
    else:
        start = latest - LOOKBACK if latest else FLOOR
    if start >= end:
        raise Refusal(f"the window is empty: {start.isoformat()} is not before {end.isoformat()}", "pass --start or --end")
    return Window(start, end, kind, why)


def coerce_bound(value: datetime, kind: str) -> datetime | int:
    return int(value.timestamp()) if kind == "unix_seconds" else value


@dataclass(frozen=True)
class ReplacePlan:
    load: bool
    max_deleted: int | None
    note: str | None = None


def replace_plan(before: int, rows: int, keyed: bool) -> ReplacePlan:
    """Credible's replace guard: a fifth of the table, never under 100, may go; an empty extract is never sent."""
    allowance = max(GUARD_FLOOR, before // 5)
    if rows == 0:
        if before > allowance:
            raise Refusal(
                f"ROW_DROP_GUARD: the extract is empty and the table holds {before} rows, over the allowance of {allowance}",
                "check the source; `reset` the sync to start over if the table should empty",
            )
        return ReplacePlan(False, None, "the extract is empty: nothing loads, and the table keeps its rows")
    if keyed:
        return ReplacePlan(True, allowance)
    if before - rows > allowance:
        raise Refusal(
            f"ROW_DROP_GUARD: the table would shrink from {before} to {rows} rows, over the allowance of {allowance}",
            "check the source; `reset` the sync to start over if the shrink is right",
        )
    # A keyless replace counts an edited row as one delete plus one insert, so any rewrite of the table may delete all of it.
    return ReplacePlan(True, before)


def load_body(spec: Spec, objects: Sequence[str], run: str, max_deleted: int | None) -> dict[str, Any]:
    body: dict[str, Any] = {"mode": spec.mode}
    if spec.key:
        body["key"] = list(spec.key)
    body["objects"] = list(objects)
    body["commitMessage"] = commit_message(run, spec)
    if spec.mode == "merge":
        body["cursor"] = spec.cursor
    else:
        body["maxDeletedRows"] = max_deleted
    return body


def explain_failure(chain: Sequence[tuple[str, str]]) -> Refusal:
    """A dlt failure, from its exception chain (class name, message), as a refusal with the fix."""
    names = {name for name, _ in chain}
    innermost = (chain[-1][1].strip().splitlines() or [""])[-1][:400] if chain else "unknown"
    if "IncrementalCursorInvalidCoercion" in names:
        # dlt compares bound > cursor, so the second type in the TypeError is the cursor's.
        compared = re.search(r"instances of '[\w.]+' and '([\w.]+)'", innermost)
        cursor_type = compared.group(1) if compared else None
        fix = f"make the cursor a datetime or an int in an add_map, like {ADD_MAP_EXAMPLE}"
        if cursor_type == "int":
            fix = "an int cursor is unix seconds: give the incremental an int initial_value, like initial_value=0, or pass --start as digits"
        elif cursor_type == "datetime.datetime":
            fix = "the cursor is a datetime but the window is in unix seconds: pass --start and --end as ISO 8601, or `reset` the sync if its stored cursor is an int"
        return Refusal(f"dlt cannot compare the cursor with the window: {innermost}", fix)
    for _, message in reversed(chain):
        found = next((line.strip() for line in message.splitlines() if "Contract on" in line), None)
        if found:
            return Refusal(f"a column changed type within this run: {found[:400]}", "make the field one type in an add_map")
    return Refusal(f"dlt failed: {chain[-1][0] if chain else 'error'}: {innermost}", RERUN_FIX)


def fix_for(error: ApiError) -> str | None:
    detail = error.detail if isinstance(error.detail, dict) else {}
    if error.reason == "LOAD_COLUMN_MISMATCH":
        column, table_type, load_type = detail.get("column"), detail.get("tableType"), detail.get("loadType")
        violation = detail.get("violation")
        if violation == "type_change":
            if not table_type:  # also sent when DuckLake refuses to widen the stored column, so the cause is not known
                return (
                    f"`{column}`: make it one type across this run's rows in an add_map; "
                    f"if it already is, the table cannot widen it to {load_type}: `reset` the sync to rebuild the table with the new type"
                )
            return (
                f"`{column}` is {table_type} in the table and {load_type} in this run: "
                "cast it back in an add_map, or `reset` the sync to rebuild its tables with the new type"
            )
        if violation in ("null_key", "missing_key"):
            return "a primary_key column is missing or NULL in the rows: fix the source or the primary_key"
        if violation in ("missing_cursor", "cursor_type"):
            return "the cursor column is missing from the rows, or is not an integer or a timestamp: fix it in an add_map"
        if violation in ("reserved_name", "case_collision", "no_columns"):
            return "rename the offending field in the source"
        if violation == "not_null":
            return "a NOT NULL column has a NULL or no value in the rows: give every row a value for it in an add_map, or `reset` the sync"
        if violation == "missing_column":
            return "the table has a column these rows lack: add it back in an add_map, or `reset` the sync"
        return "change the rows to match the table, or `reset` the sync to rebuild it"
    if error.reason == "LOAD_DELETE_LIMIT_EXCEEDED":
        return "the replace would delete more rows than the guard allows: check the source, or `reset` the sync if the shrink is right"
    if error.reason == "OBJECT_UNREADABLE":
        return "Publisher could not read the staged file (kept below): run again"
    if error.reason == "OBJECT_OUTSIDE_DATA_PATH":
        return "the staged files are outside the catalog's data path: use a catalog whose data path is a local directory this machine writes"
    if error.reason == "LOAD_TOO_LARGE":
        return "give the stream a primary_key, narrow the window with --start/--end, or raise PUBLISHER_ADMIN_MEMORY_LIMIT and PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE"
    if error.reason == "LOAD_BUSY":
        return "another load is running: wait for it, then run again"
    if error.reason == "LOAD_IN_PROGRESS":
        return "an earlier send of this load, or an earlier write to the table, is still running on the server: wait for it, then run again"
    if error.reason == "LOAD_FILES_LOST":
        return "the table's files are missing from storage: drop that table (`DELETE /catalogs/<c>/schemas/<s>/tables/<t>` on the admin API) or `reset` the sync, then run again"
    if error.reason == "LOAD_CONFLICT":
        return "another request changed the table while this load ran, and nothing was written: run again"
    if error.reason == "SCHEMA_IS_DESTINATION":
        return "a storage destination builds into this schema: use another sync name or catalog"
    if error.reason == "TABLE_OWNED_ELSEWHERE":
        return "a materialization build wrote this table, so a package may serve it: use another sync name or catalog, or drop it through that package's drop route on Publisher's serving API (the admin API's table DELETE does not check whether a package serves it)"
    if error.reason == "IDEMPOTENCY_KEY_REUSED":
        return "the load's key was used for a different request: run again, a new run gets new keys"
    if error.reason == "CATALOG_DATABASE_NOT_CONFIGURED":
        return "start Publisher with PUBLISHER_ADMIN_CATALOG_DATABASE set to the Postgres connection string"
    return None


def local_data_path(recorded: str) -> str:
    if re.match(r"^[a-z][a-z0-9+.-]*://", recorded, re.IGNORECASE):
        raise Refusal(
            f"catalog data path {recorded!r} is not a local directory",
            "dlt-sync stages files on this machine: use a catalog whose data path is local",
        )
    return recorded.rstrip("/") or "/"


def staging_dir(data_path: str, sync: str, run: str | None = None) -> Path:
    """Where a sync's staged files live, for `run` and `reset` alike."""
    root = Path(data_path) / STAGING_DIR / sync
    return root / run if run else root


# ---------------------------------------------------------------------------- Publisher's admin API


class Admin:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")

    def call(
        self,
        method: str,
        path: str,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        timeout: int = READ_TIMEOUT,
    ) -> tuple[int, Any]:
        request = urllib.request.Request(
            self.base + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json", **(headers or {})},
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw = response.read().decode()
                return response.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as error:
            raise _api_error(error) from None
        except urllib.error.URLError as error:
            if isinstance(error.reason, ConnectionRefusedError):
                raise Refusal(
                    f"Publisher's admin API is not reachable at {self.base}",
                    "start Publisher with PUBLISHER_ADMIN_PORT and PUBLISHER_ADMIN_CATALOG_DATABASE set, or pass --admin",
                ) from None
            raise LostReply(str(error.reason)) from None
        except (http.client.HTTPException, OSError) as error:
            raise LostReply(str(error)) from None

    def get(self, path: str) -> Any:
        return self.call("GET", path)[1]

    def load(self, path: str, body: Mapping[str, Any], key: str) -> tuple[int, Any]:
        """Send a load; a 5xx or a lost reply is sent once more under the same Idempotency-Key, which makes the resend safe."""
        for attempt in (0, 1):
            try:
                return self.call("POST", path, body, {"Idempotency-Key": key}, LOAD_TIMEOUT)
            except ApiError as error:
                if error.status < 500 or error.reason == "CATALOG_DATABASE_NOT_CONFIGURED" or attempt:
                    raise
            except LostReply as error:
                if attempt:
                    raise Refusal(f"no reply from Publisher ({error})", "run again: the load is safe to resend") from None
        raise AssertionError("unreachable")


def _api_error(error: urllib.error.HTTPError) -> ApiError:
    try:
        body = json.loads(error.read().decode())
        return ApiError(error.code, body.get("reason"), str(body.get("message", error.reason)), body.get("detail"))
    except (ValueError, AttributeError):
        return ApiError(error.code, None, str(error.reason))


def _segment(name: str) -> str:
    return urllib.parse.quote(name, safe="")


def table_path(catalog: str, sync: str, stream: str) -> str:
    return f"/catalogs/{_segment(catalog)}/schemas/{_segment(sync)}/tables/{_segment(stream)}"


@dataclass
class State:
    exists: bool
    columns: tuple[str, ...]
    load: Mapping[str, Any] | None
    absent: str  # why there is no load, when there is none


def newest_load(admin: Admin, path: str) -> Mapping[str, Any] | None:
    """The newest load, newest first. A page counts snapshots, not loads, so an empty page with a cursor is followed."""
    page = admin.get(f"{path}/loads?limit=1")
    while not page["items"]:
        if not page.get("nextCursor"):
            return None
        page = admin.get(f"{path}/loads?limit=1&after={urllib.parse.quote(page['nextCursor'], safe='')}")
    return page["items"][0]


def read_state(admin: Admin, catalog: str, sync: str, stream: str) -> State:
    path = table_path(catalog, sync, stream)
    try:
        table = admin.get(path)
    except ApiError as error:
        if error.reason == "TABLE_NOT_FOUND":
            return State(False, (), None, "the table does not exist yet")
        raise
    load = newest_load(admin, path)
    return State(True, tuple(column["name"] for column in table["columns"]), load, "the table has no listed load")


def ensure_catalog(admin: Admin, catalog: str) -> str:
    """The catalog's local data path, creating the catalog under ~/.dlt-sync when Publisher has none of that name."""
    segment = f"/catalogs/{_segment(catalog)}"
    try:
        found = admin.get(segment)
    except ApiError as error:
        if error.reason != "CATALOG_NOT_FOUND":
            raise
        created = Path(os.path.abspath(os.path.expanduser(f"~/.dlt-sync/{catalog}")))
        created.mkdir(parents=True, exist_ok=True)
        found = admin.call("POST", "/catalogs", {"name": catalog, "dataPath": created.as_posix()})[1]
    data_path = local_data_path(found["dataPath"])
    try:
        Path(data_path).mkdir(parents=True, exist_ok=True)
        writable = os.access(data_path, os.W_OK)
    except OSError:
        writable = False
    if not writable:
        raise Refusal(f"catalog data path {data_path} is not writable", "use a catalog whose data path this user can write")
    return data_path


# ---------------------------------------------------------------------------- dlt and pyarrow adapters


def versions() -> tuple[str, str]:
    import dlt
    import pyarrow

    return dlt.__version__, pyarrow.__version__


def snake_case() -> Callable[[str], str]:
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    return NamingConvention().normalize_identifier


def load_source(target: str) -> Any:
    """Import `<file.py>:<source>` with dlt's project dir on the file's directory, so its .dlt/ config is read."""
    path_text, _, attribute = target.rpartition(":")
    if not path_text or not attribute:
        raise Refusal(f"{target!r} is not <file.py>:<source>", "name the file and the dlt source in it, like example_source.py:shop")
    path = Path(path_text).resolve()
    if not path.is_file():
        raise Refusal(f"{path} does not exist")
    os.environ.update(DLT_ENV)
    os.environ["DLT_PROJECT_DIR"] = str(path.parent)
    sys.path.insert(0, str(path.parent))
    from dlt.extract.source import DltSource

    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = module
    spec.loader.exec_module(module)
    if not hasattr(module, attribute):
        raise Refusal(f"{path.name} has no {attribute!r}")
    found = getattr(module, attribute)
    source = found if isinstance(found, DltSource) else found()
    if not isinstance(source, DltSource):
        raise Refusal(f"{target} is not a dlt source", "decorate it with @dlt.source")
    return source


@dataclass
class Facts:
    table: Mapping[str, Any]
    cursor_path: str | None
    initial_value: Any


def introspect(resource: Any) -> Facts:
    """The resource's table hints and incremental, read after iter() binds them and before the author's code runs."""
    from dlt.extract.incremental import Incremental

    if resource._pipe.has_parent:
        raise Refusal(f"{resource.name} is a transformer, not a stream", "yield its rows from a resource, or leave it out with --streams")
    iterator = iter(resource)
    try:
        incremental = resource.incremental
        incremental = incremental if isinstance(incremental, Incremental) else getattr(incremental, "incremental", None)
        try:
            table = resource.compute_table_schema()
        except Exception as error:  # noqa: BLE001 - dlt raises its own type for hints computed from the data
            if type(error).__name__ == "DataItemRequiredForDynamicTableHints":
                raise Refusal(f"{resource.name} has a dynamic table name or hint", "give the resource one static name") from None
            raise
        return Facts(table, incremental.cursor_path if incremental else None, incremental.initial_value if incremental else None)
    finally:
        iterator.close()


def apply_window(resource: Any, cursor_path: str, start: datetime | int, end: datetime | int) -> None:
    import dlt

    # "include" because Credible's runner uses no dlt incremental, so a NULL-cursor row loads there.
    resource.apply_hints(incremental=dlt.sources.incremental(cursor_path, initial_value=start, end_value=end, on_cursor_value_missing="include"))


@dataclass
class Staged:
    path: Path
    rows: int
    columns: dict[str, str]


@dataclass
class Sink:
    out_dir: Path
    stream: str
    files: list[Staged] = field(default_factory=list)
    refusal: Refusal | None = None  # the rule a staged file broke; dlt wraps the sink's exception, so the rule rides here
    _count: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def next_path(self) -> Path:
        with self._lock:  # dlt runs two load workers
            self._count += 1
            return self.out_dir / f"{self.stream}.{self._count}.parquet"


def describe_type(arrow_type: Any) -> str:
    import pyarrow as pa

    return "json" if arrow_type == pa.json_() else str(arrow_type)


def rewrite_file(path: str, json_columns: set[str], target: Path) -> Staged:
    """The normalized file without dlt's columns and with its JSON columns typed JSON, written to its staging path."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = pq.ParquetFile(path)
    schema = source.schema_arrow
    keep = [name for name in schema.names if name not in DLT_COLUMNS]
    fields = [pa.field(n, pa.json_(), schema.field(n).nullable) if n in json_columns else schema.field(n) for n in keep]
    out_schema = pa.schema(fields)
    with pq.ParquetWriter(target, out_schema) as writer:
        for batch in source.iter_batches(batch_size=REWRITE_BATCH_ROWS, columns=keep):
            columns = [
                pa.ExtensionArray.from_storage(pa.json_(), batch.column(i)) if name in json_columns else batch.column(i)
                for i, name in enumerate(keep)
            ]
            writer.write_batch(pa.RecordBatch.from_arrays(columns, schema=out_schema))
    return Staged(target, source.metadata.num_rows, {f.name: describe_type(f.type) for f in out_schema})


def make_destination(sink: Sink) -> Any:
    import dlt
    from dlt.common.destination.exceptions import DestinationTerminalException

    @dlt.destination(name="dlt_sync", **DESTINATION)
    def stage(path: str, table: Any) -> None:
        target = sink.next_path()
        try:
            json_columns = {name for name, column in table["columns"].items() if column.get("data_type") == "json"}
            sink.files.append(rewrite_file(path, json_columns, target))
        except Exception as error:  # noqa: BLE001 - dlt retries any other exception five times
            target.unlink(missing_ok=True)
            if isinstance(error, Refusal):
                sink.refusal = error
            raise DestinationTerminalException(f"{type(error).__name__}: {error}") from error

    return stage


def _dense_type(kind: Any) -> Any:
    import pyarrow as pa

    if pa.types.is_dictionary(kind):
        return _dense_type(kind.value_type)
    if pa.types.is_struct(kind):
        return pa.struct([field_.with_type(_dense_type(field_.type)) for field_ in kind])
    if pa.types.is_map(kind):
        return pa.map_(_dense_type(kind.key_type), _dense_type(kind.item_type))
    if pa.types.is_fixed_size_list(kind):
        return pa.list_(kind.value_field.with_type(_dense_type(kind.value_type)), kind.list_size)
    if pa.types.is_large_list(kind):
        return pa.large_list(kind.value_field.with_type(_dense_type(kind.value_type)))
    if pa.types.is_list(kind):
        return pa.list_(kind.value_field.with_type(_dense_type(kind.value_type)))
    return kind


def _dense(item: Any) -> Any:
    """The item with every dictionary decoded to its values, as the runner's url source does."""
    kinds = [_dense_type(column.type) for column in item.columns]
    columns = [c if c.type == kind else c.cast(kind) for c, kind in zip(item.columns, kinds, strict=True)]
    return type(item).from_arrays(columns, names=item.schema.names)


def _scalar(value: Any) -> str:
    return base64.b64encode(value).decode("ascii") if isinstance(value, (bytes, bytearray)) else str(value)


def _key(key: Any) -> str:
    if isinstance(key, str):
        return key
    return json.dumps(key) if key is None or isinstance(key, (bool, int, float)) else _scalar(key)


def _jsonable(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {_key(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


def _dumps(value: Any) -> str:
    kwargs: dict[str, Any] = {"separators": (",", ":"), "default": _scalar, "ensure_ascii": False, "allow_nan": False}
    try:
        return json.dumps(value, **kwargs)
    except (ValueError, TypeError):
        return json.dumps(_jsonable(value), **kwargs)


def _json_text(values: list[Any], map_type: bool = False) -> Any:
    import pyarrow as pa

    text = [None if v is None else _dumps({_key(k): x for k, x in v} if map_type else v) for v in values]
    return pa.ExtensionArray.from_storage(pa.json_(), pa.array(text, type=pa.string()))


def _nested_to_json(item: Any) -> Any:
    """The item with each struct, list and map column as one compact JSON text column typed json, as the runner's url source writes it."""
    import pyarrow as pa

    columns = [
        _json_text(c.to_pylist(), map_type=pa.types.is_map(c.type)) if pa.types.is_nested(c.type) else c for c in item.columns
    ]
    return type(item).from_arrays(columns, names=item.schema.names)


def json_hinted(item: Any) -> Any:
    """An Arrow table or batch with nested columns made JSON text, then its pa.json_() columns as plain strings hinted json so the staged column is typed JSON."""
    import dlt
    import pyarrow as pa

    if not isinstance(item, (pa.Table, pa.RecordBatch)):
        return item
    item = _nested_to_json(_dense(item))
    names = [field_.name for field_ in item.schema if field_.type == pa.json_()]
    if not names:
        return item

    def storage(column: Any) -> Any:
        if isinstance(column, pa.ChunkedArray):
            return pa.chunked_array([chunk.storage for chunk in column.chunks], type=column.type.storage_type)
        return column.storage

    columns = [storage(column) if name in names else column for name, column in zip(item.schema.names, item.columns, strict=True)]
    hints = dlt.mark.make_hints(columns={name: {"name": name, "data_type": "json"} for name in names})
    return dlt.mark.with_hints(type(item).from_arrays(columns, names=item.schema.names), hints)


def failed_job_reason(info: Any, limit: int = 300) -> str:
    """The last line of the first failed job's message, where dlt keeps the cause after its traceback."""
    for package in info.load_packages:
        for job in package.jobs.get("failed_jobs", ()):
            lines = [line.strip() for line in (job.failed_message or "").splitlines() if line.strip()]
            if lines:
                last = re.sub(r"^(?:\w+\.)*DestinationTerminalException: ", "", lines[-1])  # stage's own wrapper
                return last if len(last) <= limit else last[: limit - 3] + "..."
    return ""


def extract_stream(resource: Any, stream: str, out_dir: Path, workdir: Path) -> tuple[list[Staged], set[str]]:
    """Run the resource's items through a bare append resource and the destination; the staged files and the field names seen."""
    import dlt
    import pyarrow as pa

    out_dir.mkdir(parents=True, exist_ok=True)
    sink = Sink(out_dir, stream)
    seen: set[str] = set()
    counted = 0

    def rows() -> Iterator[Any]:
        nonlocal counted
        for item in resource:
            if counted < RENAME_SAMPLE_ROWS and isinstance(item, (dict, pa.Table, pa.RecordBatch)):
                seen.update(item.schema.names if isinstance(item, (pa.Table, pa.RecordBatch)) else item)
                counted += 1
            yield json_hinted(item)

    pipeline = dlt.pipeline(
        pipeline_name=f"dlt-sync-{stream}",
        destination=make_destination(sink),
        dataset_name="staging",
        pipelines_dir=str(workdir / "pipelines"),
        dev_mode=False,
    )
    pipeline.config.restore_from_destination = False

    def discard() -> None:
        for staged in sink.files:
            staged.path.unlink(missing_ok=True)

    try:
        info = pipeline.run(dlt.resource(rows(), name=stream, write_disposition="append"), schema_contract=CONTRACT)
    except Exception as error:  # noqa: BLE001 - dlt wraps every failure; the chain says which
        discard()
        if sink.refusal:
            raise sink.refusal from None
        chain: list[tuple[str, str]] = []
        cause: BaseException | None = error
        while cause is not None:
            chain.append((type(cause).__name__, str(cause)))
            cause = cause.__cause__
        raise explain_failure(chain) from None
    if sink.refusal or info.has_failed_jobs:  # a run that did not raise can still have lost a file
        discard()
        if sink.refusal:
            raise sink.refusal
        reason = failed_job_reason(info)
        raise Refusal(
            f"dlt could not stage every file of {stream}, so the rows are partial" + (f": {reason}" if reason else ""),
            RERUN_FIX,
        )
    return sink.files, seen


def sample_rows(path: Path, count: int = 3) -> list[dict[str, Any]]:
    import pyarrow.parquet as pq

    for batch in pq.ParquetFile(path).iter_batches(batch_size=count):
        return batch.to_pylist()
    return []


# ---------------------------------------------------------------------------- commands


def warn(message: str) -> None:
    print(f"warning: {message}", file=sys.stderr)


def fail(message: str, fix: str | None) -> None:
    print(f"error: {message}", file=sys.stderr)
    if fix:
        print(f"fix: {fix}", file=sys.stderr)


def short(value: Any, limit: int = 200) -> str:
    text = json.dumps(value, default=str)
    return text if len(text) <= limit else text[: limit - 3] + "..."


def stream_name(resource: Any, normalize: Callable[[str], str]) -> str:
    """A resource's stream: its static table name, else its name, as `spec_from_hints` reads it from the table schema."""
    table_name = getattr(resource, "table_name", None)
    return normalize(table_name if isinstance(table_name, str) else resource.name)


def select_streams(source: Any, wanted: str | None, normalize: Callable[[str], str]) -> list[Any]:
    available = list(source.selected_resources.values())
    if wanted:
        names = list(dict.fromkeys(normalize(name.strip()) for name in wanted.split(",") if name.strip()))
        present = {stream_name(resource, normalize) for resource in available}
        unknown = [name for name in names if name not in present]
        if unknown:
            raise Refusal(f"no stream named {', '.join(unknown)}", f"the source has: {', '.join(sorted(present))}")
        available = [resource for name in names for resource in available if stream_name(resource, normalize) == name]
    return available


def check_unique_streams(planned: Sequence[tuple[Any, Spec, Any]]) -> None:
    """Two resources on one stream would share a table, staged files and load key, and Publisher would replay the first load for the second."""
    originals: dict[str, str] = {}
    for resource, spec, _ in planned:
        if spec.stream in originals:
            raise Refusal(
                f"resources {originals[spec.stream]!r} and {resource.name!r} are both the stream {spec.stream}",
                "give one a different name or table_name in the source: two streams cannot share a table",
            )
        originals[spec.stream] = resource.name


def report_load(status: int, load: Mapping[str, Any], said: set[str]) -> None:
    """Print what a load did; `said` holds the once-per-run notes already printed."""
    counts = (
        f"{load['rowsInserted']} inserted, {load['rowsReplaced']} replaced, {load['rowsUnchanged']} unchanged, {load['rowsDeleted']} deleted"
    )
    tail = f"rowCount {load['rowCount']}" + (f", cursorMax {load['cursorMax']}" if load.get("cursorMax") is not None else "")
    if status == 200:
        print(f"  no change ({counts}); {tail}")
        return
    print(f"  loaded {counts}; {tail}")
    if "columnsWidened" not in load:
        if "widening" not in said:
            said.add("widening")
            print("  widening report unavailable on this Publisher: a column a run widens would not be listed")
    elif load["columnsWidened"]:
        print(f"  Credible may refuse this run: it widened {', '.join(load['columnsWidened'])}, and Credible's runner freezes a column's type")


def run_guarded(stream: str, step: Callable[[], None]) -> bool:
    """Run one stream's step, printing its failure; True when it failed, so the other streams still run."""
    try:
        step()
    except Refusal as refusal:
        fail(f"stream {stream}: {refusal}", refusal.fix)
    except ApiError as error:
        fail(f"stream {stream}: Publisher refused it: {error.status} {error.reason}: {error}", fix_for(error))
        if error.detail:
            print(f"  detail {short(error.detail, 400)}", file=sys.stderr)
    except LostReply as error:
        fail(f"stream {stream}: no reply from Publisher ({error})", "run again")
    except OSError as error:
        fail(f"stream {stream}: {error}", "check the staging directory's permissions and free space, then run again")
    else:
        return False
    return True


def remove_staged(files: Iterable[Staged]) -> None:
    """Delete the staged files of a committed load; one that will not go is a warning, since the load is done."""
    for staged in files:
        try:
            staged.path.unlink(missing_ok=True)
        except OSError as error:
            warn(f"the load committed, but {staged.path} could not be removed: {error}")


def sync_stream(
    resource: Any,
    spec: Spec,
    facts: Facts,
    args: argparse.Namespace,
    admin: Admin | None,
    sync: str,
    run: str,
    stage_dir: Path,
    workdir: Path,
    normalize: Callable[[str], str],
    said: set[str],
) -> None:
    print(f"stream {spec.stream}: {spec.mode}" + (f", key {','.join(spec.key)}" if spec.key else ", keyless") + (f", cursor {spec.cursor}" if spec.cursor else ""))
    state = State(False, (), None, "check keeps no state") if admin is None else read_state(admin, args.catalog, sync, spec.stream)
    if spec.mode == "replace" and state.exists and state.load is None:
        raise Refusal(
            f"table {sync}.{spec.stream} exists but lists no load, so a replace cannot be guarded",
            f"`reset {sync}` and run again",
        )
    if spec.cursor:
        window = resolve_window(
            args.start, args.end, state.load, spec.cursor, state.absent, datetime.now(UTC).replace(microsecond=0), facts.initial_value
        )
        apply_window(resource, facts.cursor_path, coerce_bound(window.start, window.kind), coerce_bound(window.end, window.kind))
        print(f"  window {window.start.isoformat()} to {window.end.isoformat()} ({window.kind})" + (f": {window.why}" if window.why else ""))
    hints = declared_type_hints(facts.table)
    if hints:
        warn(f"stream {spec.stream}: Credible ignores the column type hints on {', '.join(hints)} and infers each type from the values")

    files, seen = extract_stream(resource, spec.stream, stage_dir, workdir)
    columns: dict[str, str] = {}
    for staged in files:
        columns.update({name: kind_ for name, kind_ in staged.columns.items() if name not in columns})
    rows = sum(staged.rows for staged in files)
    check_columns(columns, state.columns, spec)
    for original, normalized in renamed_fields(seen, normalize).items():
        print(f"  field {original!r} is column {normalized}")
    print(f"  rows {rows} in {len(files)} file(s)")
    if columns:
        print("  columns " + ", ".join(f"{name} {kind_}" for name, kind_ in columns.items()))
    for row in (sample_rows(files[0].path) if files else []):
        print(f"  sample {short(row)}")

    max_deleted: int | None = None
    if spec.mode == "replace":
        before = int(state.load["rowCount"]) if state.load else 0
        plan = replace_plan(before, rows, bool(spec.key))
        if not plan.load:
            print(f"  {plan.note}")
            return
        max_deleted = plan.max_deleted
    elif not rows:
        print("  no rows in the window: nothing to load")
        return
    body = load_body(spec, [staged.path.as_posix() for staged in files], run, max_deleted)
    if admin is None:
        print(f"  load body {short({**body, 'objects': [staged.path.name for staged in files]}, 600)}")
        return

    status, load = admin.load(f"{table_path(args.catalog, sync, spec.stream)}/loads", body, idempotency_key(run, spec))
    report_load(status, load, said)
    remove_staged(files)


def sync_command(args: argparse.Namespace, serve: bool) -> int:
    bound_kind(args.start, args.end)
    for message in check_pins(*versions()):
        warn(message)
    workdir = Path(tempfile.mkdtemp(prefix="dlt-sync-"))
    os.environ["DLT_DATA_DIR"] = str(workdir / "dlt-data")
    try:
        normalize = snake_case()
        source = load_source(args.target)
        sync = normalize(args.sync or source.name)
        if sync != (args.sync or source.name):
            print(f"sync name {(args.sync or source.name)!r} is {sync}")
        check_sync_name(sync, args.catalog)
        resources = select_streams(source, args.streams, normalize)
        planned: list[tuple[Any, Spec, Facts]] = []
        refusals = 0
        for resource in resources:
            try:
                facts = introspect(resource)
                planned.append((resource, spec_from_hints(facts.table, normalize, facts.cursor_path is not None), facts))
            except Refusal as refusal:
                fail(str(refusal), refusal.fix)
                refusals += 1
        if refusals:
            return 1
        check_unique_streams(planned)

        admin: Admin | None = Admin(args.admin) if serve else None
        run = uuid.uuid4().hex
        if admin:
            data_path = ensure_catalog(admin, args.catalog)
            admin.call("PUT", f"/catalogs/{_segment(args.catalog)}/schemas/{_segment(sync)}")
            stage_root = staging_dir(data_path, sync, run)
        else:
            stage_root = workdir / "staged"
        print(f"sync {sync}, run {run}" + (f", catalog {args.catalog}" if admin else ""))

        failed = False
        said: set[str] = set()
        for resource, spec, facts in planned:
            step = functools.partial(sync_stream, resource, spec, facts, args, admin, sync, run, stage_root, workdir, normalize, said)
            if not run_guarded(spec.stream, step):
                continue
            failed = True
            if admin and any(stage_root.glob(f"{spec.stream}.*.parquet")):
                print(f"  staged files kept in {stage_root}", file=sys.stderr)
        with contextlib.suppress(OSError):
            stage_root.rmdir()  # empty once every stream loaded
        return 1 if failed else 0
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def reset_command(args: argparse.Namespace) -> int:
    check_sync_name(args.sync, args.catalog)
    admin = Admin(args.admin)
    catalog = f"/catalogs/{_segment(args.catalog)}"
    recorded = admin.get(catalog)["dataPath"]  # read first, so a lost reply here cannot fail a drop that succeeded
    admin.call("DELETE", f"{catalog}/schemas/{_segment(args.sync)}")
    with contextlib.suppress(Refusal):  # a catalog on remote storage has no staging directory here
        staging = staging_dir(local_data_path(recorded), args.sync)
        try:
            shutil.rmtree(staging)
        except FileNotFoundError:
            pass  # nothing was kept
        except OSError as error:
            warn(f"could not remove the staged files in {staging}: {error}")
    print(f"dropped sync {args.sync}: its tables are gone; the next run starts from scratch")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dlt_sync.py", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    def server(command: argparse.ArgumentParser) -> None:
        command.add_argument("--admin", default=DEFAULT_ADMIN)
        command.add_argument("--catalog", default=DEFAULT_CATALOG)

    for name in ("check", "run"):
        command = commands.add_parser(name)
        command.add_argument("target", help="<file.py>:<source>")
        command.add_argument("--sync")
        command.add_argument("--streams")
        command.add_argument("--start")
        command.add_argument("--end")
        if name == "run":
            server(command)
        else:
            command.set_defaults(catalog=DEFAULT_CATALOG)
    reset = commands.add_parser("reset")
    reset.add_argument("sync")
    server(reset)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)  # captured stdout is block-buffered, which prints each error: before its stream header
    try:
        if args.command == "reset":
            return reset_command(args)
        return sync_command(args, serve=args.command == "run")
    except Refusal as refusal:
        fail(str(refusal), refusal.fix)
    except ApiError as error:
        fail(f"Publisher refused it: {error.status} {error.reason}: {error}", fix_for(error))
    except LostReply as error:
        fail(f"no reply from Publisher ({error})", "run again")
    return 1


if __name__ == "__main__":
    sys.exit(main())
