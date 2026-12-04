#!/usr/bin/env python3
"""Pull a hosted deployment's query and build history into rows `ingest` takes.

  python3 eval.py hosted-history --set <set-dir> --logs-environment <env> --since 2026-11-01 --out pulled/
  python3 eval.py ingest --set <set-dir> --queries pulled/queries.jsonl --builds pulled/builds.jsonl

Step H1 of the optimization loop for a package served by a hosted Publisher
whose logs are kept as a Malloy package of their own (`--logs-package`,
default `request_logs`), with two sources:

- `query_access`: one row per query, from Publisher's access record: how long
  it took, the warehouse bytes it scanned, which table answered it, and its
  shape (`shape_key` is the same for every run of one question).
- `table_builds`: one row per table a materialization run built: rows, build
  time, bytes the build read, and where the table is stored.

local_history.py writes the same rows from a Publisher on this machine, so
the history model reads both the same way.

Rows are read for the served package only (`[model] package`), since
`--since`. The access record keeps given names, never their values, so a
replay of a dashboard query takes its values from elsewhere.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # the agent computer mounts this package read-only

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import config  # noqa: E402
import publisher_rest  # noqa: E402
import rules  # noqa: E402


def names(v: Any) -> str | None:
    """A JSON array of given names (as text or a list) as a sorted comma list."""
    if v in (None, ""):
        return None
    got = json.loads(v) if isinstance(v, str) else v
    return ",".join(sorted(str(x) for x in got or [])) or None


def query_row(r: dict[str, Any]) -> dict[str, Any]:
    """One `query_access` row as a `prod_queries` row. The access record has no
    id of its own, and one trace can hold several queries, so the time, trace
    and shape name it."""
    at = str(r.get("timestamp"))
    rid = hashlib.sha256(f"{at}|{r.get('trace_id')}|{r.get('shape_key')}|"
                         f"{r.get('duration_ms')}".encode()).hexdigest()[:24]
    tier = r.get("served_by_tier")
    return {
        "execution_id": rid,
        "at": at,
        "environment": r.get("environment_name"),
        "package": r.get("package"),
        "model_version": r.get("version"),
        "model_path": r.get("model_path"),
        "source": r.get("source"),
        "query_text": None,
        "origin": None,
        "served_by": rules.answered_by_hosted(r),
        "table_id": r.get("served_by_table_id"),
        "duration_ms": r.get("duration_ms"),
        "execution_ms": r.get("execution_time_ms"),
        "bytes": None,
        # Null is unreported, never zero.
        "bytes_scanned": r.get("scanned_bytes"),
        "row_count": r.get("row_count"),
        "status": r.get("outcome"),
        "engine": None if tier is None else ("credible" if tier == "storage" else "warehouse"),
        "shape_key": r.get("shape_key"),
        "given_names": names(r.get("given_names_json")),
    }


def build_row(r: dict[str, Any]) -> dict[str, Any]:
    """One `table_builds` row as a `prod_table_builds` row. The build event
    carries its end and duration; the start is the one less the other."""
    end, ms = r.get("timestamp"), r.get("duration_ms")
    started = None
    if end is not None and ms is not None:
        t = dt.datetime.fromisoformat(str(end).replace("Z", "+00:00"))
        started = (t - dt.timedelta(milliseconds=float(ms))).isoformat()
    return {
        "build_id": f"{r.get('run_id')}|{r.get('source_entity_id')}",
        "package": r.get("package"),
        "model_version": r.get("version"),
        "table_id": r.get("source_entity_id"),
        "source": r.get("source_name"),
        "kind": r.get("kind"),
        "grain": None,
        "started_at": started,
        "build_ms": ms,
        "rows": r.get("rows"),
        "bytes": None,
        "bytes_scanned": r.get("bytes_read"),
        "storage_destination": r.get("destination_name"),
        "status": "ok" if r.get("result") == "built" else r.get("result"),
    }


def write(path: pathlib.Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", required=True)
    ap.add_argument("--logs-environment", required=True,
                    help="the environment that serves the logs package")
    ap.add_argument("--logs-package", default="request_logs")
    ap.add_argument("--logs-model", default=None,
                    help="the logs package's model file (default: <logs-package>.malloy)")
    ap.add_argument("--since", required=True, help="a date, such as 2026-11-01")
    ap.add_argument("--out", type=pathlib.Path, required=True)
    a = ap.parse_args(argv)
    cfg = config.load(pathlib.Path(a.set_dir))
    served = cfg.get("model", "package")
    base = cfg.model_publisher()
    model = a.logs_model or f"{a.logs_package}.malloy"
    for source, to_row, name in (("query_access", query_row, "queries"),
                                 ("table_builds", build_row, "builds")):
        q = (f"run: {source} -> {{ where: package = '{served}' and `timestamp` >= @{a.since}; "
             f"select: * }}")
        got = publisher_rest.query(base, a.logs_environment, a.logs_package, model, q, timeout=300)
        rows = [to_row(r) for r in got]
        write(a.out / f"{name}.jsonl", rows)
        print(f"{len(rows)} {name} -> {a.out / (name + '.jsonl')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
