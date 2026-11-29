#!/usr/bin/env python3
"""Pull a local Publisher's query and build history into rows `ingest` takes.

  python3 eval.py local-history --set <set-dir> --publisher-db <server-root>/publisher.db --out pulled/
  python3 eval.py local-history --set <set-dir> --log publisher.log --builds --out pulled/
  python3 eval.py ingest --set <set-dir> --queries pulled/queries.jsonl --builds pulled/builds.jsonl

Step H1 of the optimization loop for a Publisher on this machine, such as the
one a host's dev command runs. A hosted deployment's history comes from its own
log skill instead; both write the same rows.

Queries come from the access record, one per query (docs/access-record.md in
the Publisher repo), read from either:

- `--publisher-db`: the `workload_log` table Publisher keeps in its metadata
  database when started with `PUBLISHER_WORKLOAD_LOG_STORE=on`. A running
  server holds the file, so it is copied first and the copy is read with the
  `duckdb` command line. Each row has the time it was recorded.
- `--log`: the server's log, every `Access record` line. The readable log
  format carries no time, so each row gets the time the log file was last
  written; prefer the database.

Builds come from `GET …/packages/{pkg}/materializations` (`--builds`): each
run's manifest lists every table it built, with rows, build time, the bytes it
scanned and where it is stored.

Pull before the server is started again: a server started with `--init` wipes
`publisher.db`, the workload log and the build records with it.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import config  # noqa: E402
import publisher_rest  # noqa: E402

ANSI = re.compile(r"\x1b\[[0-9;]*m")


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
        "served_by": sb.get("kind") or ("live" if record.get("servedFrom") in (None, "live") else
                                         record.get("servedFrom")),
        "table_id": sb.get("tableId"),
        "duration_ms": record.get("durationMs"),
        "execution_ms": record.get("executionTimeMs"),
        "bytes": None,
        "bytes_scanned": record.get("scannedBytes"),
        "row_count": record.get("rowCount"),
        "status": record.get("outcome"),
        "engine": None if sb.get("tier") is None else ("credible" if sb["tier"] == "storage" else "warehouse"),
        "shape_key": shape.get("key"),
        "given_names": ",".join(sorted(record.get("givenNames") or [])) or None,
    }


def from_db(path: pathlib.Path) -> list[dict[str, Any]]:
    """Rows of a copy of `publisher.db`'s workload_log."""
    if not shutil.which("duckdb"):
        raise SystemExit("--publisher-db needs the duckdb command line. Fix: install it "
                         "(brew install duckdb), or read the server log with --log")
    with tempfile.TemporaryDirectory() as tmp:
        copy = pathlib.Path(tmp) / "publisher.db"
        shutil.copy(path, copy)
        wal = path.with_name(path.name + ".wal")
        if wal.is_file():
            shutil.copy(wal, copy.with_name(copy.name + ".wal"))
        got = subprocess.run(["duckdb", "-readonly", "-json", str(copy), "-c",
                              "select recorded_at, record from workload_log order by recorded_at"],
                             capture_output=True, text=True)
        if got.returncode:
            raise SystemExit(f"could not read workload_log from {path}: {got.stderr.strip()[:300]}. "
                             f"Was the server started with PUBLISHER_WORKLOAD_LOG_STORE=on?")
    out = []
    for r in json.loads(got.stdout or "[]"):
        rec = r["record"] if isinstance(r["record"], dict) else json.loads(r["record"])
        out.append(query_row(rec, str(r["recorded_at"])))
    return out


def from_log(path: pathlib.Path) -> list[dict[str, Any]]:
    """Every `Access record` line of a server log, JSON or readable format."""
    mtime = dt.datetime.fromtimestamp(path.stat().st_mtime, dt.timezone.utc).isoformat()
    out = []
    for n, line in enumerate(path.read_text(errors="replace").splitlines()):
        if "Access record" not in line:
            continue
        line = ANSI.sub("", line)
        try:
            if line.lstrip().startswith("{"):
                rec = json.loads(line)
            else:
                rec = json.loads(line[line.index("{", line.index("Access record")):])
        except (ValueError, json.JSONDecodeError):
            continue
        # Keyed by the line itself and its place in the file, so pulling the
        # same log twice adds nothing, and two identical queries are two rows.
        rid = hashlib.sha256(f"{path.resolve()}|{n}|{line}".encode()).hexdigest()[:24]
        out.append(query_row(rec, rec.get("timestamp") or mtime, rid))
    return out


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
    ap.add_argument("--publisher-db", type=pathlib.Path)
    ap.add_argument("--log", type=pathlib.Path)
    ap.add_argument("--builds", action="store_true",
                    help="also read every materialization run's builds from the server")
    ap.add_argument("--out", type=pathlib.Path, required=True)
    a = ap.parse_args(argv)
    if not (a.publisher_db or a.log or a.builds):
        raise SystemExit("nothing to pull. Fix: --publisher-db <server-root>/publisher.db, "
                         "--log <server log>, or --builds")
    cfg = config.load(pathlib.Path(a.set_dir))
    if a.publisher_db or a.log:
        rows = from_db(a.publisher_db) if a.publisher_db else from_log(a.log)
        write(a.out / "queries.jsonl", rows)
        print(f"{len(rows)} queries -> {a.out / 'queries.jsonl'}")
    if a.builds:
        got = builds(cfg.model_publisher(), cfg.get("model", "environment"),
                     cfg.get("model", "package"))
        write(a.out / "builds.jsonl", got)
        print(f"{len(got)} table builds -> {a.out / 'builds.jsonl'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
