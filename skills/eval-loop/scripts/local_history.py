#!/usr/bin/env python3
"""Pull a local Publisher's query and build history into rows `ingest` takes.

  python3 eval.py local-history --set <set-dir> --publisher http://localhost:4000 --out pulled/
  python3 eval.py local-history --set <set-dir> --log <server root>/publisher.log --out pulled/
  python3 eval.py ingest --set <set-dir> --queries pulled/queries.jsonl --builds pulled/builds.jsonl

Step H1 of the optimization loop for a Publisher on this machine, such as the
one a host's dev command runs. A hosted deployment's history comes from the
host's own skill, which writes the same rows from its logs.

Two ways to read it, which give rows of one shape:

- **`--publisher <url>`**, for a Publisher that has the logs store, with
  the store and its package on, the default (`GET /api/v0/environments`
  lists `logs`). It
  reads the `logs` package over REST: `queries` (one access record per
  query) and `builds` (one row per table a run built or failed to build).
  Each row is named by the store's `event_id` and timed by its
  `recorded_at`, so pulling again adds nothing twice. Use this one when the
  server has the store.
- **`--log <file>`**, for an older release, or a server with the store or its
  package off (the servers serve.py starts turn the package off). It reads
  the server's log at `info`: an `Access record` line per query
  (docs/access-record.md in the Publisher repo) and a
  `materialization.build.finished` (or `.build.failed`) line per table a run
  built. A rotated `<log>.1` beside it is read first, so the two are one
  history. The readable log format carries no time on a line, so each line
  takes the time of the session it is in (a `--- <command> started <time>
  ...` line, which a host's dev command writes), else the file's last write.
  A row is named by its session, its text and how many identical lines came
  before it in that session. A long session whose log rotates twice can lose
  its session line, and then some rows are named like ones already stored
  and are dropped; the store path has no such gap.

`--builds` also reads each materialization run's manifest from the running
server (`GET …/packages/{pkg}/materializations`), which adds where each table
is stored; it lasts only as long as the server's own records.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import re
import sys
from typing import Any, Iterable

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import config  # noqa: E402
import publisher_rest  # noqa: E402
import rules  # noqa: E402

ANSI = re.compile(r"\x1b\[[0-9;]*m")
SESSION = re.compile(r"^---\s.*?\bstarted\s+(\S+)")
EVENTS = ("Access record", "materialization.build.finished", "materialization.build.failed")


def query_row(record: dict[str, Any], at: str, rid: str | None = None) -> dict[str, Any]:
    """One access record as a `prod_queries` row. The record has no id of its
    own, so `rid` names it (where it was read from), else its time, shape and
    duration do."""
    sb = ((record.get("path") or {}).get("servedBy") or {}) if isinstance(record.get("path"), dict) else {}
    shape = record.get("shape") or {}
    origin = "draft" if record.get("draft") else None
    return {
        "execution_id": rid or f"{record.get('environment')}|{record.get('package')}|{at}|"
                               f"{shape.get('key')}|{record.get('durationMs')}",
        "at": at,
        "environment": record.get("environment"),
        "package": record.get("package"),
        "model_version": record.get("version"),
        "model_path": record.get("modelPath"),
        "source": record.get("source"),
        "query_text": None,
        "origin": origin,
        "served_by": rules.answered_by_record(record),
        "table_id": sb.get("tableId"),
        "duration_ms": record.get("durationMs"),
        "execution_ms": record.get("executionTimeMs"),
        "bytes": None,
        "bytes_scanned": record.get("scannedBytes"),
        "row_count": record.get("rowCount"),
        "status": record.get("outcome"),
        "engine": rules.ran_on(rules.answered_by_record(record), sb.get("tier")),
        "shape_key": shape.get("key"),
        "given_names": ",".join(sorted(record.get("givenNames") or [])) or None,
    }


def build_row(event: str, rec: dict[str, Any], at: str, rid: str) -> dict[str, Any]:
    """One build log line as a `prod_table_builds` row. The line is written
    when the build ends, so it starts its duration earlier. Bytes the line
    leaves out are unreported, not zero."""
    ms = rec.get("durationMs")
    started = at
    try:
        t = dt.datetime.fromisoformat(str(at).replace("Z", "+00:00"))
        if ms is not None:
            started = (t - dt.timedelta(milliseconds=float(ms))).isoformat()
    except ValueError:
        pass
    return {
        "build_id": f"{rec.get('runId')}|{rec.get('sourceEntityId')}" if rec.get("runId") else rid,
        "package": rec.get("packageName"),
        "model_version": rec.get("version"),
        "table_id": rec.get("sourceEntityId"),
        "source": rec.get("sourceName"),
        "kind": rec.get("kind"),
        "grain": None,
        "started_at": started,
        "build_ms": ms,
        "rows": rec.get("rows"),
        "bytes": None,
        "bytes_scanned": rec.get("bytesRead"),
        "storage_destination": rec.get("destinationName"),
        "status": "ok" if event.endswith("finished") else "error",
    }


def log_files(log: pathlib.Path) -> list[pathlib.Path]:
    """The rotated file first, then the current one: one history in order."""
    rotated = log.with_name(log.name + ".1")
    return [p for p in (rotated, log) if p.is_file()]


def events(files: Iterable[pathlib.Path]) -> Iterable[tuple[str, dict[str, Any], str, str]]:
    """Each event line as (event, fields, time, id), in order across files."""
    session, seen = None, {}
    for path in files:
        fallback = dt.datetime.fromtimestamp(path.stat().st_mtime, dt.timezone.utc).isoformat()
        for raw in path.read_text(errors="replace").splitlines():
            line = ANSI.sub("", raw)
            m = SESSION.match(line)
            if m:
                session, seen = m.group(1), {}
                continue
            event = next((e for e in EVENTS if e in line), None)
            if not event:
                continue
            try:
                rec = (json.loads(line) if line.lstrip().startswith("{")
                       else json.loads(line[line.index("{", line.index(event)):]))
            except (ValueError, json.JSONDecodeError):
                continue
            n = seen.get(line, 0)
            seen[line] = n + 1
            rid = hashlib.sha256(f"{session}|{n}|{line}".encode()).hexdigest()[:24]
            yield event, rec, rec.get("timestamp") or session or fallback, rid


# What `left_out` counts a query of the `logs` environment under.
LOGS_READ = "of the logs environment"


def from_log(log: pathlib.Path, left_out: dict[str, int] | None = None,
             keep_logs_environment: bool = False
             ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(queries, builds) from a server log and its rotated file.

    A query the server refused or could not run (an access record whose
    `outcome` is not `ok`: `denied_filter`, `denied_lock`, `refused_surface`,
    `bad_request` on 0.22) ran nothing, so it is no row: its few ms would
    read as a fast live query. It is counted in `left_out` by outcome. A
    query of an environment named `logs` is no row either, and is counted
    under LOGS_READ: on a server with the logs store it is this history being
    read (by `--publisher`, say), not traffic. A server whose own environment
    is named `logs` has no logs store, and that environment's queries are its
    traffic: `keep_logs_environment` keeps them. The log alone cannot tell
    the two apart."""
    queries, built = [], []
    for event, rec, at, rid in events(log_files(log)):
        if event == "Access record":
            if (not keep_logs_environment
                    and rec.get("environment") == publisher_rest.LOGS_ENVIRONMENT):
                if left_out is not None:
                    left_out[LOGS_READ] = left_out.get(LOGS_READ, 0) + 1
                continue
            outcome = rec.get("outcome")
            if outcome not in (None, "ok"):
                if left_out is not None:
                    left_out[str(outcome)] = left_out.get(str(outcome), 0) + 1
                continue
            queries.append(query_row(rec, at, rid))
        else:
            built.append(build_row(event, rec, at, rid))
    return queries, built


# What a server without the logs store is read with instead.
FALLBACK = "--log <server root>/publisher.log"

# What a build row reads from the store's `builds` source, as its log line names it.
BUILD_FIELDS = {"run_id": "runId", "package": "packageName", "version": "version",
                "source_entity_id": "sourceEntityId", "source_name": "sourceName",
                "kind": "kind", "duration_ms": "durationMs", "rows": "rows",
                "bytes_read": "bytesRead"}


def from_store(base: str, left_out: dict[str, int] | None = None
               ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(queries, builds) from the server's logs store, the rows `from_log`
    makes from the same events. A row's id is the store's `event_id` and its
    time the store's `recorded_at`. A refused query is left out and counted,
    as in `from_log`; a refused build is left out, as the log path never sees
    one. A query of the `logs` environment is filtered out by the server and
    so not counted: the store never holds a configured `logs` environment's
    traffic, because the built-in one, and its store, step aside for it."""
    queries = []
    not_logs = f"environment != {publisher_rest.malloy_literal(publisher_rest.LOGS_ENVIRONMENT)}"
    for r in publisher_rest.logs_rows(base, "queries", ["event_id", "recorded_at", "record"],
                                      where=not_logs, fallback=FALLBACK):
        rec = publisher_rest.json_object(r.get("record"))
        outcome = rec.get("outcome")
        if outcome not in (None, "ok"):
            if left_out is not None:
                left_out[str(outcome)] = left_out.get(str(outcome), 0) + 1
            continue
        queries.append(query_row(rec, publisher_rest.utc_iso(r.get("recorded_at")), r["event_id"]))
    built = []
    fields = ["event_id", "recorded_at", "outcome",
              *(f"`{c}`" if c in ("package", "rows") else c for c in BUILD_FIELDS)]
    for r in publisher_rest.logs_rows(base, "builds", fields, fallback=FALLBACK):
        outcome = r.get("outcome")
        if outcome not in ("built", "failed", "cancelled"):
            continue
        rec = {name: r.get(col) for col, name in BUILD_FIELDS.items() if r.get(col) is not None}
        event = "materialization.build.finished" if outcome == "built" else "materialization.build.failed"
        built.append(build_row(event, rec, publisher_rest.utc_iso(r.get("recorded_at")), r["event_id"]))
    # In time order, as the log path reads them; the pages are in id order.
    queries.sort(key=lambda q: (q["at"] or "", q["execution_id"]))
    built.sort(key=lambda b: (b["started_at"] or "", b["build_id"]))
    return queries, built


def builds(base: str, environment: str, package: str) -> list[dict[str, Any]]:
    """Every table each materialization run built, as `prod_table_builds` rows."""
    runs = publisher_rest.get_json(
        base, f"/api/v0/environments/{environment}/packages/{package}/materializations")
    runs = runs if isinstance(runs, list) else (runs or {}).get("materializations") or []
    out = []
    for run in runs:
        rid = run.get("id") or run.get("materializationId")
        full = run if (run.get("manifest") or {}).get("entries") else publisher_rest.get_json(
            base, f"/api/v0/environments/{environment}/packages/{package}/materializations/{rid}")
        entries = ((full or {}).get("manifest") or {}).get("entries") or {}
        for key, e in (entries.items() if isinstance(entries, dict) else []):
            if not isinstance(e, dict):
                continue
            out.append({
                "build_id": f"{rid}|{key}",
                "package": package,
                "model_version": full.get("versionId") or (full.get("metadata") or {}).get("versionId"),
                "table_id": e.get("physicalTableName") or key,
                "source": e.get("sourceName"),
                "kind": e.get("origin") or "persist",
                "grain": ",".join(e.get("grain") or []) or None,
                "started_at": full.get("startedAt") or full.get("createdAt"),
                "build_ms": e.get("buildDurationMs"),
                "rows": e.get("rowCount"),
                "bytes": e.get("sizeBytes"),
                "bytes_scanned": e.get("queryCostBytes"),
                "storage_destination": e.get("storageDestinationName"),
                "status": "error" if e.get("error") else "ok",
            })
    return out


def write(path: pathlib.Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__.split("\n")[0],
        epilog="Use --publisher for a server with the logs store (GET /api/v0/environments "
               "lists `logs`). "
               "Use --log for an older release, or a server with the store or its package off.")
    ap.add_argument("--set", dest="set_dir", required=True)
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--publisher", metavar="URL",
                     help="the server's REST address, such as http://localhost:4000; reads its "
                          "logs store (the `logs` package)")
    src.add_argument("--log", type=pathlib.Path,
                     help="the server's log, such as <server root>/publisher.log; <log>.1 is read "
                          "too. For a server without the logs store")
    ap.add_argument("--keep-logs-environment", action="store_true",
                    help="with --log, keep queries of an environment named `logs`. Pass it when "
                         "that environment is the server's own, not the built-in logs store")
    ap.add_argument("--builds", action="store_true",
                    help="also read every materialization run's builds from the running server "
                         "(--publisher, else the set's model server)")
    ap.add_argument("--out", type=pathlib.Path, required=True)
    a = ap.parse_args(argv)
    if not (a.publisher or a.log or a.builds):
        raise SystemExit("nothing to pull. Fix: --publisher http://localhost:4000, "
                         "--log <server root>/publisher.log, or --builds")
    built: list[dict[str, Any]] = []
    if a.publisher or a.log:
        left_out: dict[str, int] = {}
        if a.publisher:
            try:
                queries, built = from_store(a.publisher, left_out)
            except publisher_rest.LogsStoreMissing as exc:
                raise SystemExit(str(exc))
        else:
            if not log_files(a.log):
                raise SystemExit(f"no log at {a.log}. Fix: name the server's own log: "
                                 f"publisher.log in its server root (serve.py writes it there)")
            queries, built = from_log(a.log, left_out, a.keep_logs_environment)
        write(a.out / "queries.jsonl", queries)
        print(f"{len(queries)} queries -> {a.out / 'queries.jsonl'}"
              + (f"; left out {sum(left_out.values())} ("
                 + ", ".join(f"{n} {o}" for o, n in sorted(left_out.items())) + ")" if left_out else "")
              + (". If `logs` is an environment of your own, not the built-in logs store, "
                 "pass --keep-logs-environment" if a.log and left_out.get(LOGS_READ) else ""))
    if a.builds:
        cfg = config.load(pathlib.Path(a.set_dir))
        built += builds(a.publisher or cfg.model_publisher(), cfg.get("model", "environment"),
                        cfg.get("model", "package"))
    write(a.out / "builds.jsonl", built)
    print(f"{len(built)} table builds -> {a.out / 'builds.jsonl'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
