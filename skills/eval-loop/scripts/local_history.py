#!/usr/bin/env python3
"""Pull a local Publisher's query and build history into rows `ingest` takes.

  python3 eval.py local-history --set <set-dir> --log <server root>/publisher.log --out pulled/
  python3 eval.py ingest --set <set-dir> --queries pulled/queries.jsonl --builds pulled/builds.jsonl

Step H1 of the optimization loop for a Publisher on this machine, such as the
one a host's dev command runs. A hosted deployment's history comes from the
host's own skill, which writes the same rows from its logs.

Both come from the server's log at `info`:

- an `Access record` line per query (docs/access-record.md in the Publisher
  repo): how long it took, the warehouse bytes it scanned, which table answered
  it, and its shape;
- a `materialization.build.finished` (or `.build.failed`) line per table a
  run built: rows, build time, the bytes the build read.

`--log` names the current file; a rotated `<log>.1` beside it is read first, so
the two are one history. The readable log format carries no time on a line,
so each line takes the time of the session it is in (a
`--- <command> started <time> ...` line, which a host's dev command
writes), else the file's last write. A row is
named by its session, its text and how many identical lines came before it in
that session, so pulling again, or after the file rotates, adds nothing twice,
and two identical queries are two rows.

`--builds` also reads each materialization run's manifest from the running
server (`GET …/packages/{pkg}/materializations`), which adds where each table
is stored; it lasts only as long as the server's own records.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # the agent computer mounts this package read-only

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


def from_log(log: pathlib.Path, left_out: dict[str, int] | None = None
             ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(queries, builds) from a server log and its rotated file.

    A query the server refused or could not run (an access record whose
    `outcome` is not `ok`: `denied_filter`, `denied_lock`, `refused_surface`,
    `bad_request` on 0.22) ran nothing, so it is no row: its few ms would
    read as a fast live query. It is counted in `left_out` by outcome."""
    queries, built = [], []
    for event, rec, at, rid in events(log_files(log)):
        if event == "Access record":
            outcome = rec.get("outcome")
            if outcome not in (None, "ok"):
                if left_out is not None:
                    left_out[str(outcome)] = left_out.get(str(outcome), 0) + 1
                continue
            queries.append(query_row(rec, at, rid))
        else:
            built.append(build_row(event, rec, at, rid))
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
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", required=True)
    ap.add_argument("--log", type=pathlib.Path,
                    help="the server's log, such as <server root>/publisher.log; <log>.1 is read too")
    ap.add_argument("--builds", action="store_true",
                    help="also read every materialization run's builds from the running server")
    ap.add_argument("--out", type=pathlib.Path, required=True)
    a = ap.parse_args(argv)
    if not (a.log or a.builds):
        raise SystemExit("nothing to pull. Fix: --log <server root>/publisher.log, or --builds")
    built: list[dict[str, Any]] = []
    if a.log:
        if not log_files(a.log):
            raise SystemExit(f"no log at {a.log}. Fix: name the server's own log: "
                             f"publisher.log in its server root (serve.py writes it there)")
        left_out: dict[str, int] = {}
        queries, built = from_log(a.log, left_out)
        write(a.out / "queries.jsonl", queries)
        print(f"{len(queries)} queries -> {a.out / 'queries.jsonl'}"
              + (f"; left out {sum(left_out.values())} refused or failed ("
                 + ", ".join(f"{n} {o}" for o, n in sorted(left_out.items())) + ")" if left_out else ""))
    if a.builds:
        cfg = config.load(pathlib.Path(a.set_dir))
        built += builds(cfg.model_publisher(), cfg.get("model", "environment"),
                        cfg.get("model", "package"))
    if a.log or a.builds:
        write(a.out / "builds.jsonl", built)
        print(f"{len(built)} table builds -> {a.out / 'builds.jsonl'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
