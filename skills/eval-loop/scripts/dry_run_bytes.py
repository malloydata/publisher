#!/usr/bin/env python3
"""What BigQuery would scan for each workload query and each table's build,
from a BigQuery dry run, before anything runs. Stdlib only; used by
`simulate --dry-run-bytes`.

A dry run scans nothing and costs nothing. BigQuery answers it with the
bytes the query would read (`totalBytesProcessed`). For each query:

1. Publisher compiles the Malloy to SQL (`POST …/models/<path>/compile` with
   `includeSql`), which runs nothing.
2. `bq query --dry_run` sends that SQL to BigQuery.

Every number this file returns is marked `dry_run`, apart from the bytes a
query reported when it ran (`reported`). It never stands in for an unknown
with 0: a query whose dry run failed keeps no number, and the reason is kept.

It needs direct access to BigQuery: a `bigquery` connection on the
environment, a project to bill the dry run to, and the `bq` command. Through
a proxy (a `publisher` connection to a host) it skips, and says why, unless
`--bq-project` names a project: then `bq` sends each dry run straight to
that project, never through the proxy. The SQL still comes from the local
Publisher's compile.
"""
from __future__ import annotations

import json
import pathlib
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))


DRY_RUN = "dry_run"
REPORTED = "reported"


def bigquery_access(base: str, environment: str, package: str,
                    project: str | None = None) -> tuple[str | None, str | None]:
    """(the project to bill dry runs to, None) when this machine can dry-run
    the package's BigQuery queries, else (None, why not). Read from the
    connections the server lists for the environment, then the package.
    Through a proxy, `project` (--bq-project) says this machine can reach
    BigQuery itself, so the dry run goes to it directly with `bq`."""
    import publisher_rest   # only a dry run asks the server this way
    if not shutil.which("bq"):
        return None, "the bq command is not installed, so no dry run can be sent to BigQuery"
    conns: list[dict[str, Any]] = []
    env = f"api/v0/environments/{urllib.parse.quote(environment)}"
    for path in (f"{env}/connections", f"{env}/packages/{urllib.parse.quote(package)}/connections"):
        try:
            got = publisher_rest.get_json(base, path)
        except Exception:                                   # noqa: BLE001 - a route a server lacks
            continue
        conns += [c for c in (got if isinstance(got, list) else []) if isinstance(c, dict)]
    types = sorted({str(c.get("type")) for c in conns})
    bq = [c for c in conns if c.get("type") == "bigquery"]
    if not bq:
        if "publisher" in types:
            if project:
                return project, None
            return None, ("the package reaches its warehouse through a proxy (a publisher connection), "
                          "so this machine has no direct BigQuery access to dry-run against. "
                          "Fix: pass --bq-project <project> to send it to BigQuery directly with bq")
        return None, (f"no BigQuery connection (the server lists {', '.join(types) or 'none'}), "
                      "so there is nothing to dry-run")
    if project:
        return project, None
    for c in bq:
        cfg = c.get("bigqueryConnection") or {}
        p = cfg.get("billingProjectId") or cfg.get("defaultProjectId")
        if p:
            return p, None
    return None, ("the BigQuery connection names no project to bill a dry run to. "
                  "Fix: simulate --dry-run-bytes --bq-project <project>")


def compile_sql(base: str, environment: str, package: str, model: str, malloy: str,
                givens: dict[str, Any] | None = None) -> tuple[str | None, str | None]:
    """(the SQL Publisher would run for `malloy`, None), or (None, why not).
    Compiles only; nothing runs."""
    import publisher_rest
    url = (f"{base.rstrip('/')}/api/v0/environments/{urllib.parse.quote(environment)}"
           f"/packages/{urllib.parse.quote(package)}/models/{urllib.parse.quote(model, safe='')}/compile")
    body: dict[str, Any] = {"source": malloy, "includeSql": True}
    if givens:
        body["givens"] = givens
    req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json",
                                          **publisher_rest.auth_headers(url)})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            d = json.loads(r.read())
    except urllib.error.HTTPError as e:
        return None, f"compile answered HTTP {e.code}: {e.read().decode(errors='replace')[:200]}"
    except Exception as e:                                  # noqa: BLE001
        return None, f"compile failed: {str(e)[:200]}"
    if d.get("sql"):
        return d["sql"], None
    probs = "; ".join(p.get("message", "") for p in d.get("problems") or [] if p.get("severity") == "error")
    return None, f"compile returned no SQL{': ' + probs[:200] if probs else ''}"


Runner = Callable[..., Any]


def dry_run(sql: str, project: str, run: Runner = subprocess.run) -> tuple[int | None, str | None]:
    """(the bytes BigQuery says `sql` would scan, None), or (None, why not).
    A dry run reads no data and is free."""
    try:
        p = run(["bq", f"--project_id={project}", "--format=json", "query", "--dry_run",
                 "--use_legacy_sql=false", sql], capture_output=True, text=True, timeout=120)
    except Exception as e:                                  # noqa: BLE001
        return None, f"bq did not run: {str(e)[:200]}"
    if p.returncode != 0:
        return None, f"the dry run failed: {(p.stderr or p.stdout or '').strip()[-300:]}"
    # bq prints warnings before the job; the job is the last line that parses.
    for line in reversed((p.stdout or "").splitlines()):
        try:
            job = json.loads(line)
        except ValueError:
            continue
        stats = (job.get("statistics") or {})
        n = (stats.get("query") or {}).get("totalBytesProcessed", stats.get("totalBytesProcessed"))
        if n is not None:
            return int(n), None
    return None, "the dry run answered no totalBytesProcessed"


def build_query(t: dict[str, Any]) -> str | None:
    """The Malloy whose SQL a table's build runs, or None when it cannot be
    written from the table alone: a rollup groups by its grain and
    aggregates its measures; an extract selects its columns; a stored copy
    selects every field of its source (an upper bound: the copy may be
    narrower)."""
    src = t.get("source")
    if not src or t.get("kind") == "answer":
        return None
    if t.get("kind") == "rollup":
        parts = []
        if t.get("grain"):
            parts.append("group_by: " + ", ".join(t["grain"]))
        if t.get("measures"):
            parts.append("aggregate: " + ", ".join(t["measures"]))
        return f"run: {src} -> {{ {'; '.join(parts)} }}" if parts else None
    if t.get("kind") == "extract" and t.get("columns"):
        return f"run: {src} -> {{ select: {', '.join(t['columns'])} }}"
    if t.get("kind") in ("materialized", "extract"):
        return f"run: {src} -> {{ select: * }}"
    return None


def annotate(base: str, environment: str, package: str, rows: list[dict[str, Any]],
             tables: list[dict[str, Any]], project: str | None = None,
             run: Runner = subprocess.run) -> dict[str, Any]:
    """Dry-run every workload query and every table's build. Sets
    `dry_run_bytes` on each query row and `dry_run_build_bytes` on each
    table, with `*_error` where the dry run could not say. Returns what
    happened, for the simulation's record: `skipped` and why, or the counts,
    the failures, and a cross-check of the dry run against the bytes the
    queries reported when they ran."""
    proj, why = bigquery_access(base, environment, package, project)
    if proj is None:
        return {"skipped": why}
    failed: list[str] = []
    model_of: dict[str, str] = {}
    for r in rows:
        src = (r.get("shape") or {}).get("sourceName") or r.get("source")
        if src and r.get("modelPath"):
            model_of.setdefault(src, r["modelPath"])
        sql, err = compile_sql(base, environment, package, r.get("modelPath") or "index.malloy",
                               r.get("sent") or r.get("query") or "", r.get("givens"))
        n, err = dry_run(sql, proj, run) if sql else (None, err)
        r["dry_run_bytes"], r["dry_run_error"] = n, err
        if err:
            failed.append(f"{r.get('qid')}: {err}")
    for t in tables:
        q = build_query(t)
        if q is None:
            t["dry_run_build_error"] = "no build query can be written for this table"
            continue
        sql, err = compile_sql(base, environment, package, model_of.get(t["source"]) or "index.malloy", q)
        n, err = dry_run(sql, proj, run) if sql else (None, err)
        t["dry_run_build_bytes"], t["dry_run_build_error"] = n, err
        if err:
            failed.append(f"build of {t.get('name') or t['source']}: {err}")
    return {"project": proj, "queries": sum(1 for r in rows if r.get("dry_run_bytes") is not None),
            "builds": sum(1 for t in tables if t.get("dry_run_build_bytes") is not None),
            "failed": failed, "cross_check": cross_check(rows)}


def cross_check(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Where a query both reported its bytes and was dry-run: how many, and
    the dry run over what it reported (1 is agreement). A result the cache
    answered reports 0, so it is left out. None when no query has both."""
    pairs = [(r["dry_run_bytes"], r["query_cost_bytes"]) for r in rows
             if isinstance(r.get("dry_run_bytes"), (int, float))
             and isinstance(r.get("query_cost_bytes"), (int, float)) and r["query_cost_bytes"] > 0]
    if not pairs:
        return None
    ratios = sorted(d / q for d, q in pairs)
    return {"queries": len(pairs), "median_ratio": round(ratios[len(ratios) // 2], 3),
            "min_ratio": round(ratios[0], 3), "max_ratio": round(ratios[-1], 3)}


def live_bytes(r: dict[str, Any]) -> tuple[float | None, str | None]:
    """The bytes one live run of a query scans, and where the number came
    from: what the query reported when it ran (`reported`), else its dry run
    (`dry_run`), else (None, None): unknown, never 0."""
    if r.get("query_cost_bytes") is not None:
        return r["query_cost_bytes"], REPORTED
    if r.get("dry_run_bytes") is not None:
        return r["dry_run_bytes"], DRY_RUN
    return None, None
