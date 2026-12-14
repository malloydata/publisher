#!/usr/bin/env python3
"""Re-run a run's accepted queries against the served package, and time them. Stdlib only.

  python3 query_replay.py --set <set-dir> --from <run> [--label <name>]
                          [--baseline <replay>] [--target-version 1.2.0]
                          [--repeats 5] [--slice <name> | --tag <t> | --only <qid>]
  # or: python3 eval.py query-replay --set <set-dir> --from baseline-01 --label perf-01

No answering agent and no judge run. The queries come from `--from`:

  an answer run   each case it scored a pass, with the query the answer rested
                  on (`final_query`, `final_givens`, `final_model_path`)
  a query replay  the same queries that replay ran, so two replays always
                  time the same work

or from `--queries <file>`, a workload file: one JSON object per line with
`query` and optionally `count`, `modelPath`, `givens`, `qid` and `surface`. That
is for the queries people ran, from a host's logs. Each query's `count` weighs
it in `weighted_ms`, the total by how often each query ran, and `surface`
splits it by what asked (reference/query-performance.md has the format). A
notebook `modelPath` resolves to the model it imports; a model the package no
longer serves is left out, counted.

Each query is sent over REST once as a warm-up and then `--repeats` times. The
warm-up is not counted: the first call after a load compiles the model. The
exception is a warehouse result cache (BigQuery's): when the warm-up read bytes
and the repeats read none, the cache answered the repeats, so the warm-up's
time and bytes are the query's (`result_cache: repeats`). A query the cache
answered on every call is listed in `cached_every_call`: no call timed it.

`--cold` times every call against the warehouse instead. Each call refines the
query with a filter that is always true and different on every call
(`+ { where: 'cold-<n>' = 'cold-<n>' }`), so the warehouse cannot answer it from
its result cache. The filter reads no column, so the bytes scanned and the rows
are the query's own. It is sent only when the warm-up, sent as written, was
answered live: a stored table has no result cache, and a rollup does not take
the filter, so refining a query a rollup answers would time the wrong table. Use it for the "before" number of a speed change: real
users mostly ask a query the cache has not seen (another filter value, or a
day later), and BigQuery's cache answers in a few hundred milliseconds whatever
the query costs. A query a persisted view or query answers is sent as written too.

PER QUERY it records the median and max of the server's `executionTimeMs`, the
median round trip, `servedFrom`, `queryCostBytes`, the source the query reads,
what answered it from the path report (`served_by`: kind, table, `mode`,
`measuredOn`), and `rows_sha`, a hash of the rows that ignores row order and float noise in the
last digits. The rows themselves go in rows/<qid>.json (first 500). A
result the server's default row limit cut off (a query with no `limit:` that
got exactly that many rows) is marked `rows_capped`, and a comparison lists
it as unverifiable: its hash covers only the first rows. It blocks the
comparison when its source is one `--touched` names, or a table answered it;
otherwise it is listed and does not block. The harness's servers raise the
limit to 100,000 (serve.py), so this is rare.

`--baseline <replay>` compares this replay with an earlier one, query by query:
any query whose rows changed, or that the baseline ran and this replay did not
(unless --only or a slice left it out), is listed first and makes the exit
status 1, because a speed edit must not change an answer. A baseline replayed
with another --cold or --as-of is refused. A query the result cache answered
on every call, on either side, is not timed, so it is neither faster nor
slower. Then each query is faster,
slower, or within the band (`latency_band` in eval.toml, default 20%; a change
under `--min-delta-ms` is noise however large its ratio). `flip_table.py` prints
the same comparison for any two replays.

THE MATERIALIZATION STATE is read before the queries run and kept in run.json
(`materialization`): what each built table cost (`builds`: rows, build time,
bytes scanned), the persist sources the build plan makes and refuses,
whether their tables are bound, and the newest build. A persisted source whose
table is not bound computes live, so a "before" number taken then is a number
for the wrong thing. The replay warns about it.

THE MODEL'S STATE is read first, from `GET /api/v0/status` `loadErrors[]`,
and kept in run.json (`materialization.modelStatus`). An entry for the package
with `stale: true` means it answers from the model it compiled before its last
reload failed, not the files on disk, while every other route reads serving.
The replay refuses such a package with the server's message and the fix,
unless `--allow-stale`. A status it cannot read is recorded (`read: false`),
not refused.

SIMULATED MATERIALIZATION. On a server started with `--materialize-simulate`
(and `--watch-env`), a query routed to a table is answered live, since the
table is never built: its path report says `mode: simulated` and
`measuredOn: live`. The replay keeps which table would answer (exact) and
marks the time as not the table's (`table_time: false`, listed in the
summary's `table_not_timed`); a comparison leaves those queries out of the
speed verdict. The run records `materializationMode`.

`--target-version` pins a published version with `versionId` on every request.
REST can pin a version, unlike the MCP tools, so `latest` does not have to move.

OUTPUT, in <workdir>/runs/<label>/ unless --out says otherwise:
  run.json       the pins, phase `query-replay`
  results.jsonl  one row per query
  rows/<qid>.json
  summary.json   p50, p95, total, slow queries, per source, and the comparison
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import datetime
import hashlib
import json
import math
import os
import pathlib
import posixpath
import re
import statistics
import urllib.parse
import sys
from typing import Any, Callable

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import domains  # noqa: E402
import ledger  # noqa: E402
import rules  # noqa: E402
import slices  # noqa: E402
import run_baseline as rb  # noqa: E402
from flip_table import verdicts  # noqa: E402
import publisher_rest  # noqa: E402
from publisher_rest import (materialization_state, package_version,  # noqa: E402
                            package_versions, timed_query)

PHASE = "query-replay"
ROWS_KEPT = 500
DEFAULT_MIN_DELTA_MS = 10.0


# --------------------------------------------------------------------------- queries

def source_of(query: str | None) -> str | None:
    """The served source a query reads, or None when it cannot be read off the text.

    The last `run: <name> ->` names it. A name the query defines itself
    (`source: oi is order_items extend {…}`) is followed back to the source it
    builds on, so a query that extends `order_items` groups with `order_items`.
    """
    runs = re.findall(r"(?m)^\s*run:\s*([A-Za-z_]\w*)\s*->", query or "")
    if not runs:
        return None
    local = dict(re.findall(r"(?m)^\s*source:\s*([A-Za-z_]\w*)\s+is\s+([A-Za-z_]\w*)\b(?!\s*\.)",
                            query or ""))
    name, seen = runs[-1], set()
    while name in local and name not in seen:
        seen.add(name)
        name = local[name]
    return name


def line_qid(r: dict[str, Any], default_model: str | None) -> str:
    """A workload line's query id: its `qid`, else a hash of its query,
    givens and model (workload)."""
    key = json.dumps([r["query"], r.get("givens"), r.get("modelPath") or default_model], sort_keys=True)
    return r.get("qid") or "wl-" + hashlib.sha256(key.encode()).hexdigest()[:10]


def workload(path: pathlib.Path, default_model: str | None) -> list[dict[str, Any]]:
    """The queries of a workload file: what people actually ran, from a host's logs.

    One JSON object per line: `query` (Malloy), and optionally `modelPath`,
    `givens`, `count` (how often it ran, default 1; a positive number, since a
    workload built from logs gives runs a day, which can be a fraction), `qid` and `report`
    (the path of the report the query is a tile of, when the log says; a
    query run with a report's path as its model is read as a tile without
    it, simulate.py's domains check). The same
    query, givens and model on two lines is one query whose counts add. With no
    `qid` a query is named by a hash of those three, so the same query has the
    same name in tomorrow's file and the two replays compare.
    """
    merged: dict[str, dict[str, Any]] = {}
    for n, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        try:
            r = json.loads(line)
        except ValueError:
            raise SystemExit(f"Invalid {path}:{n}: expected one JSON object per line, got "
                             f"{line[:60]!r}. Fix: write each query as "
                             f'{{"query": "run: ...", "count": 3}}') from None
        if not isinstance(r, dict) or not isinstance(r.get("query"), str) or not r["query"].strip():
            raise SystemExit(f"Invalid {path}:{n}: expected an object with a `query` string. "
                             f'Fix: {{"query": "run: orders -> by_month"}}')
        model = r.get("modelPath") or default_model
        qid = line_qid(r, default_model)
        count = r.get("count", 1)
        # A count is runs a day when workload_from_logs.py or build_set.py
        # wrote the file, so a fraction (0.4286, three runs over a week) is valid.
        if (not isinstance(count, (int, float)) or isinstance(count, bool) or count != count
                or count <= 0 or count == float("inf")):
            raise SystemExit(f"Invalid count on {path}:{n}: expected a positive number, got "
                             f"{count!r}. Fix: leave it out for a query that ran once")
        surface = r.get("surface")
        if surface is not None and (not isinstance(surface, str) or not surface.strip()):
            raise SystemExit(f"Invalid surface on {path}:{n}: expected a short text such as "
                             f'"dashboard" or "ai", got {surface!r}. Fix: leave it out when unknown')
        report = r.get("report")
        if report is not None and (not isinstance(report, str) or not report.strip()):
            raise SystemExit(f"Invalid report on {path}:{n}: expected the report's path, such as "
                             f'"sales_dashboard.malloy", got {report!r}. Fix: leave it out when unknown')
        if qid in merged:
            merged[qid]["count"] += count
        else:
            merged[qid] = {"qid": qid, "tags": r.get("tags") or [], "query": r["query"],
                           "givens": r.get("givens"), "modelPath": model, "count": count,
                           "source": source_of(r["query"])}
            if report:
                merged[qid]["report"] = report.strip()
        if surface:
            # One query asked from two surfaces is still one query to time;
            # its runs are kept per surface, so the time splits by them.
            sc = merged[qid].setdefault("surfaces", {})
            sc[surface.strip()] = sc.get(surface.strip(), 0) + count
    for q in merged.values():
        if q.get("surfaces"):
            named = sum(q["surfaces"].values())
            if named < q["count"]:
                q["surfaces"][rules.UNNAMED_SURFACE] = q["count"] - named
    return sorted(merged.values(), key=lambda q: q["qid"])


NOTEBOOK_IMPORT = re.compile(r"""^\s*import\s+(?:\{[^}]*\}\s+from\s+)?["']([^"']+\.malloy)["']""", re.M)


def notebook_model(path: str, text: str | None) -> str | None:
    """The model a `.malloynb` imports, as a path in the package, or None
    when it imports none, or more than one (which model a query used is then
    not known)."""
    found = sorted(set(NOTEBOOK_IMPORT.findall(text or "")))
    if len(found) != 1:
        return None
    return posixpath.normpath(posixpath.join(posixpath.dirname(path), found[0]))


def fallback_model(served: set[str]) -> str | None:
    """The model a query whose own model is gone may be sent to: the
    package's `index.malloy` (where a data app sends every query), else its
    one served model; None when it serves several and no index.malloy."""
    if "index.malloy" in served:
        return "index.malloy"
    return next(iter(served)) if len(served) == 1 else None


def resolve_models(queries: list[dict[str, Any]], served: set[str] | None,
                   read: Callable[[str], str | None],
                   exports: Callable[[str], set[str] | None] = lambda m: None
                   ) -> tuple[list[dict[str, Any]], dict[str, list[str]]]:
    """The queries that can be replayed, and those left out, by why.

    A `modelPath` ending `.malloynb` is replaced by the model the notebook
    imports: the compile route refuses a notebook path, and the query reads
    that model's sources. A notebook that imports no model, or several, is
    left out. A query whose model the server no longer serves (`served`, the
    package's model paths) is left out too: the model was renamed or deleted
    since the log was written, unless the package's index.malloy (or its one
    served model) exports the query's source (`exports`: a model's source
    names), when it is sent there and counted under `remapped`. `served`
    None (the list could not be read) keeps every model."""
    kept, out = [], {"notebook": [], "gone": [], "remapped": []}
    target = fallback_model(served) if served else None
    for q in queries:
        model = q.get("modelPath")
        if model and model.endswith(".malloynb"):
            resolved = notebook_model(model, read(model))
            if not resolved:
                out["notebook"].append(q["qid"])
                continue
            q = {**q, "modelPath": resolved, "notebook": model}
            model = resolved
        if served is not None and model and model not in served:
            names = exports(target) if target else None
            if target and q.get("source") and names and q["source"] in names:
                out["remapped"].append(q["qid"])
                kept.append({**q, "modelPath": target, "loggedModelPath": model})
                continue
            out["gone"].append(q["qid"])
            continue
        kept.append(q)
    return kept, out


def queries_from(run: pathlib.Path, default_model: str | None) -> list[dict[str, Any]]:
    """The queries to replay, one per case, from an answer run or a query replay."""
    meta = json.loads((run / "run.json").read_text())
    if meta.get("phase") == PHASE:
        return [{**{k: r.get(k) for k in ("qid", "tags", "query", "givens", "modelPath")},
                 "count": r.get("count") or 1, "source": source_of(r.get("query"))}
                for r in ledger.read_jsonl(run / "results.jsonl")]
    paths: dict[str, Any] = {}
    for e in ledger.read_jsonl(run / "events.jsonl"):
        if e.get("kind") == "attempt":
            paths[e["qid"]] = e.get("final_model_path")
    out = []
    for qid, v in sorted(verdicts(run).items()):
        if v["passed"] and v.get("final_query"):
            out.append({"qid": qid, "query": v["final_query"], "givens": v.get("final_givens"),
                        "modelPath": paths.get(qid) or default_model,
                        "source": source_of(v["final_query"])})
    return out


# --------------------------------------------------------------------------- rows

# Significant digits a float keeps in `rows_sha`. It was 9, which hashed two
# answers that differ in the 10th digit as the same rows, so compare() never
# looked at them. A difference past 12 digits is summation-order noise; one
# between 9 and 12 is decided by rows_close, which needs the rows. Recorded on
# each replay row (`rows_sha_digits`): a hash made at another precision is not
# compared with this one.
ROWS_SHA_DIGITS = 12


def canon(v: Any) -> Any:
    """A value with float noise in the last digits removed. A persisted table
    can sum in another order and differ in the fifteenth digit, which is not a
    different answer."""
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, float):
        # A whole number as an int: a sum that lands on one arrives as 9212760
        # from one path and 9212760.0 from another, and the two hashed apart,
        # so every rollup over a float sum read as "rows changed".
        r = float(f"{v:.{ROWS_SHA_DIGITS}g}")
        return int(r) if r.is_integer() else r
    if isinstance(v, dict):
        return {str(k): canon(x) for k, x in v.items()}
    if isinstance(v, list):
        return [canon(x) for x in v]
    return v


def rows_sha(rows: list[Any]) -> str:
    """A hash of the rows that ignores their order."""
    lines = sorted(json.dumps(canon(r), sort_keys=True, default=str) for r in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:16]


FLOAT_REL_TOL = 1e-9   # two floats this close are the same answer


def rows_close(a: list[Any], b: list[Any]) -> bool:
    """The same rows, in any order, with floats equal to a relative 1e-9: a
    stored table can sum in another order and land a hair off the live sum,
    and rounding both to a number of digits can still split two such values
    across a rounding boundary."""
    if len(a) != len(b):
        return False

    def key(r: Any) -> str:     # orders rows by everything but float noise
        return json.dumps(canon_coarse(r), sort_keys=True, default=str)

    def close(x: Any, y: Any) -> bool:
        if isinstance(x, bool) or isinstance(y, bool) or x is None or y is None:
            return x == y
        if isinstance(x, (int, float)) and isinstance(y, (int, float)):
            return math.isclose(x, y, rel_tol=FLOAT_REL_TOL, abs_tol=0.0) or x == y
        if isinstance(x, dict) and isinstance(y, dict):
            return set(x) == set(y) and all(close(x[k], y[k]) for k in x)
        if isinstance(x, list) and isinstance(y, list):
            return len(x) == len(y) and all(close(p, q) for p, q in zip(x, y))
        return x == y
    return all(close(x, y) for x, y in zip(sorted(a, key=key), sorted(b, key=key)))


def canon_coarse(v: Any) -> Any:
    """A value with floats rounded to 6 significant digits: only for sorting
    rows before `rows_close` compares them exactly enough."""
    if isinstance(v, float):
        return float(f"{v:.6g}")
    if isinstance(v, dict):
        return {str(k): canon_coarse(x) for k, x in v.items()}
    if isinstance(v, list):
        return [canon_coarse(x) for x in v]
    return v


# --------------------------------------------------------------------------- server

def answering_version(base: str, environment: str, package: str) -> dict[str, Any]:
    """The release of the server that ran the queries, and which server it
    is (`of`): the local Publisher, or, when the package reaches its
    warehouse through a proxy (a `publisher` connection), the host behind
    it. The host's release is read from its own `GET /api/v0/status`, at
    the origin of the connection's `connectionUri`. When the host does not
    say, the version is None (unknown), never the local one, which is kept
    apart as `local`."""
    local = publisher_rest.server_version(base)
    hosts: list[str] = []
    env = f"api/v0/environments/{urllib.parse.quote(environment)}"
    for path in (f"{env}/connections", f"{env}/packages/{urllib.parse.quote(package)}/connections"):
        try:
            got = publisher_rest.get_json(base, path)
        except Exception:                                   # noqa: BLE001 - a route a server lacks
            continue
        for c in got if isinstance(got, list) else []:
            if isinstance(c, dict) and c.get("type") == "publisher":
                uri = str((c.get("publisherConnection") or {}).get("connectionUri") or "")
                origin = uri.split("/api/", 1)[0] if "/api/" in uri else ""
                if origin and origin not in hosts:
                    hosts.append(origin)
    if not hosts:
        return {"version": local, "of": "local", "local": local}
    if len(hosts) == 1:
        return {"version": publisher_rest.server_version(hosts[0]), "of": "host", "local": local}
    # Several hosts: no one release ran every query.
    return {"version": None, "of": "host", "local": local}


def model_status(base: str, environment: str, package: str) -> dict[str, Any]:
    """Whether the server serves the package's current model, from
    `GET /api/v0/status` `loadErrors[]`. An entry for the package with
    `stale: true` means it IS answering, but from the model it compiled before
    its last reload failed (or, with `transient: true`, before the database
    refused what would bring it current), not from the files on disk. Its
    package entry and its package resource both still read serving; this
    array is the only place that says so (AGENTS.md, "stale").

    `read` False when the status could not be read (an older server, a host
    that does not serve the route): unknown, never taken for current. Never
    raises."""
    try:
        got = publisher_rest.get_json(base, "api/v0/status")
    except Exception as e:                                  # noqa: BLE001 - unknown, not fatal
        return {"read": False, "stale": None, "error": str(e)[:200]}
    entries = [e for e in (got.get("loadErrors") if isinstance(got, dict) else None) or []
               if isinstance(e, dict) and e.get("package") == package
               and e.get("environment") in (None, environment)]
    stale = [e for e in entries if e.get("stale")]
    out: dict[str, Any] = {"read": True, "stale": bool(stale)}
    if stale:
        e = stale[0]
        out.update({"message": str(e.get("message") or ""), "transient": bool(e.get("transient")),
                    "failedAt": e.get("failedAt"), "codes": e.get("codes") or []})
    return out


def stale_refusal(publisher: str, environment: str, package: str, st: dict[str, Any]) -> str:
    """The refusal for a replay of a stale package: what the server said and the fix."""
    if st.get("transient"):
        why = ("the database refused what would bring it current, so it answers from what it served "
               "before. That is not a model fault: it clears once the database answers. Fix: wait for "
               "GET /api/v0/status to show no stale entry for it, then replay")
    else:
        why = ("its last reload failed, so it answers from the model it compiled before that, not "
               "the files on disk. Fix: fix the model so it compiles and let the package reload (a "
               "watched package reloads on save), check GET /api/v0/status shows no stale entry for "
               "it, then replay")
    return (f"Refused: {publisher} serves package {package} in {environment} stale: {why}. The server "
            f"says: {st.get('message') or '(no message)'}"
            + (f" (failed at {st['failedAt']})" if st.get("failedAt") else "")
            + ". Times taken now would be the old model's. Pass --allow-stale to time it on purpose.")


# --------------------------------------------------------------------------- path

def served_by(path: Any) -> dict[str, Any]:
    """What answered a query, from its path report: `kind` (`live` when no
    table did; `rollup`, `materialized`, `view`, `query`, `extract`
    otherwise), and for a table its `tableId`, `origin`, `tier` and (a rollup) `grain`, the
    table's `mode` (`simulated` when the server simulates materialization)
    and `measuredOn`: `table` when the table answered, `live` when the rows,
    time and bytes came from the warehouse instead (a simulated table, which
    does not exist, or a stored run that fell back). For an extract, its
    `extracts` (each `target`, `generation` and `dataAsOf`) and `dataAsOf`,
    the oldest of theirs: how old the answer's data is. `{"kind": None}` when
    the server sent no path report (older than 0.13): unknown, not live."""
    sb = (path or {}).get("servedBy") if isinstance(path, dict) else None
    if not isinstance(sb, dict):
        return {"kind": None}
    out = {k: sb.get(k) for k in ("kind", "tableId", "origin", "tier", "mode", "measuredOn", "grain")
           if sb.get(k) is not None}
    read = [{k: e.get(k) for k in ("target", "generation", "dataAsOf") if e.get(k) is not None}
            for e in sb.get("extracts") or [] if isinstance(e, dict)]
    if read:
        out["extracts"] = read
        ages = sorted(e["dataAsOf"] for e in read if e.get("dataAsOf"))
        if ages:
            out["dataAsOf"] = ages[0]
    return out


# The reasons a query on an extract is refused, never answered live
# (docs/extracts.md, "The EXTRACT_* errors"): 409 for the first three, 400
# for the last two. Publisher 0.25.0 answers the first three as 409
# SOURCE_REFUSED with an `extract` object and the finding's code, which name
# the reason in their place (`detail.legacyReason` is read only when a body
# carries no finding; the server keeps it for one minor). Each is a failed
# query with that reason, never a slow one. Only an extract not built here is
# worth one retry (another replica may hold a newer generation; see
# retry_once); the others, an expired copy included (every replica computes
# the same instant), belong to the build, the version or the query, and no
# retry answers them.
EXTRACT_REASONS = ("EXTRACT_AWAITING_BUILD", "EXTRACT_REFUSED", "EXTRACT_EXPIRED",
                   "EXTRACT_REFINEMENT_REFUSED", "EXTRACT_TIMEZONE_REFUSED")


def extract_refusal(got: dict[str, Any]) -> str | None:
    """The EXTRACT_* reason a call was refused with, or None: the reason
    itself (Publisher before 0.25.0), or, for a SOURCE_REFUSED that carries an
    `extract` object, the one its finding's code names (`load-table-unbuilt`
    awaiting a build, `load-table-expired` expired, an `extract-*` code
    refused). A SOURCE_REFUSED with no `extract` object is a stored table's,
    and names none."""
    reason = got.get("errorReason")
    if reason == "SOURCE_REFUSED":
        code = got.get("errorFindingCode")
        if not got.get("errorExtract"):
            # A body with no finding predates `extract` on SOURCE_REFUSED.
            reason = None if code else got.get("errorLegacyReason")
        elif code == "load-table-unbuilt":
            reason = "EXTRACT_AWAITING_BUILD"
        elif code == "load-table-expired":
            reason = "EXTRACT_EXPIRED"
        elif code:
            reason = "EXTRACT_REFUSED"
        else:
            reason = got.get("errorLegacyReason")
    return reason if reason in EXTRACT_REASONS else None


def retry_once(got: dict[str, Any]) -> bool:
    """Whether a refused call is worth one retry: only a SOURCE_REFUSED whose
    finding's code is `load-table-unbuilt` and that carries an `extract`
    object (an extract with no generation bound or visible on the replica
    that answered), or, before Publisher 0.25.0, `EXTRACT_AWAITING_BUILD`
    itself. Nothing else: not expiry, not a stored `refuse` table's
    `load-table-unbuilt`, which carries no `extract` object."""
    reason = got.get("errorReason")
    if reason == "SOURCE_REFUSED":
        return got.get("errorFindingCode") == "load-table-unbuilt" and bool(got.get("errorExtract"))
    return reason == "EXTRACT_AWAITING_BUILD"


def table_time(sb: dict[str, Any]) -> bool | None:
    """Whether a query's time is a table's: True when a table answered and
    the time was measured on it, False when a table was routed to and the time
    came from live (`measuredOn: live`, as under simulated materialization),
    None when no table answered. A server older than `measuredOn` measured a
    table's answer on the table."""
    if sb.get("kind") in ("live", None):
        return None
    return sb.get("measuredOn") != "live"


def skipped(path: Any) -> list[dict[str, Any]]:
    """Each table the router passed over for this query, and why: the path
    report's `considered[]`, with its `outcome`, `reason` (GRAIN_TOO_COARSE,
    MISSING_FIELD, ROW_LEVEL_GATE, ...), `code` for NOT_SERVED, the
    server's sentence in `detail`, the leg's own `declineCode`
    (`served_copy_filter_comparison`, ...) and, for a string comparison it
    declined, its `comparison` (`field`, `compare`, `why`). Every field is optional: a live answer
    has `servedFrom` null, and `measuredOn`, `mode` and `tableSql` appear
    only when a table is routed."""
    out, seen = [], set()
    for c in (path or {}).get("considered") or [] if isinstance(path, dict) else []:
        if not isinstance(c, dict) or not c.get("reason"):
            continue
        item = {k: c.get(k) for k in ("kind", "tableId", "outcome", "reason", "code", "detail",
                                      "declineCode", "comparison", "grain")
                if c.get(k)}
        key = json.dumps(item, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(item)
    return out


def shape(path: Any) -> dict[str, Any] | None:
    """The query's shape from its path report: `sourceName`, `groupedBy`,
    `filteredBy`, `measures`. What a table must hold to answer it."""
    q = (path or {}).get("query") if isinstance(path, dict) else None
    return q if isinstance(q, dict) else None


# --------------------------------------------------------------------------- timing

def utc_now() -> str:
    """Now, in UTC to the millisecond: a call's start or end in `call_log`."""
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def time_one(q: dict[str, Any], a: argparse.Namespace, version: str | None) -> dict[str, Any]:
    """One query: a warm-up, then `a.repeats` timed calls."""
    cold = getattr(a, "cold", False) is True

    form: list[Callable[[str, str], str] | None] = [None]   # the cache-buster in use
    # Every call sent, in order, with when it started and ended (UTC), so a
    # reconcile can tie each warehouse job to its call by time when the job
    # carries no label of ours (a host behind a proxy labels jobs itself).
    made: list[dict[str, Any]] = []

    def send(text: str) -> dict[str, Any]:
        start = utc_now()
        got = dict(timed_query(a.publisher, a.environment, a.package, q["modelPath"], text,
                               timeout=a.timeout, givens=q.get("givens"), version=version))
        sb = served_by(got.get("path"))
        # Each call's own numbers, so a call can be read alone: the server's
        # time and the round trip, its id, the bytes it read, what answered it.
        made.append({"start": start, "end": utc_now(), "role": "other", "error": bool(got.get("error")),
                     "ms": got.get("executionTimeMs"), "round_trip_ms": got.get("roundTripMs"),
                     "correlation_id": got.get("queryCorrelationId"), "bytes": got.get("queryCostBytes"),
                     "table_id": sb.get("tableId"), "tier": sb.get("tier"),
                     **({"error_text": str(got["error"])[:4096]} if got.get("error") else {}),
                     **({"error_reason": got["errorReason"]} if got.get("errorReason") else {})})
        got["_call"] = len(made) - 1
        return got

    def call(i: int, bust: bool) -> dict[str, Any]:
        buster = form[0] if bust else None
        sent = q.get("sent") or q["query"]
        text = buster(sent, f"{q.get('qid') or 'q'}-{i}-{COLD_NONCE}") if buster else sent
        got = send(text)
        if retry_once(got):
            # One retry, never more: the first attempt stays in the log as
            # `other`, and the retry's answer is the call's.
            got = send(text)
        if str(got.get("error") or "").startswith("HTTP 401"):
            # Every other call would answer 401 too: stop at the first.
            raise SystemExit(unauthorized(a.publisher))
        return got

    # The warm-up goes as written, so its path report says what answers the
    # query. Under --cold only a query answered live is refined to miss the
    # warehouse's cache: a stored table has no such cache, and the refinement
    # can stop a rollup answering (it is a filter the rollup's grain lacks).
    calls = [call(0, False)]
    for form_, text in (q.get("as_of_forms") or [])[1:]:
        # The cutoff did not run in its first form (a refined view that
        # outputs a private field): try the next, as the cold path does, and
        # keep it only when it runs.
        if not calls[0]["error"]:
            break
        was = (q["as_of_form"], q["sent"])
        q["as_of_form"], q["sent"] = form_, text
        retry = call(0, False)
        if retry["error"]:
            q["as_of_form"], q["sent"] = was
            break
        q["as_of_reason"] = f"{was[0]} did not run: {calls[0]['error'][:160]}"
        calls = [retry]
    bust = cold and not calls[0]["error"] and served_by(calls[0].get("path")).get("kind") in ("live", None)
    cold_note = None
    if bust:
        # A refined view is checked again in query scope, so a view that
        # outputs a private field fails refined ("is private") although it
        # runs as written. Then try a buster that leaves the view alone; with
        # none that compiles, time it as written and say so.
        first = None
        for f in COLD_FORMS:
            form[0] = f
            if f(q.get("sent") or q["query"], "probe") == (q.get("sent") or q["query"]):
                continue      # this form does not apply to the query's shape
            first = call(1, True)
            if not first["error"]:
                break
        if first is None or first["error"]:
            bust, form[0] = False, None
            cold_note = ("timed as written, not cold: no cache-buster compiled for this query"
                         + (f" ({first['error'][:160]})" if first and first["error"] else ""))
            first = call(1, False)
        calls.append(first)
    else:
        calls.append(call(1, False))
    calls += [call(i, bust) for i in range(2, a.repeats + 1)]
    row: dict[str, Any] = {k: q.get(k) for k in ("qid", "tags", "query", "givens",
                                                 "modelPath", "source")}
    for k in ("surfaces", "report", "notebook", "loggedModelPath", "as_of", "as_of_form", "as_of_reason",
              "as_of_not_applied"):
        if q.get(k):
            row[k] = q[k]
    row["count"] = q.get("count") or 1
    # A call's role: the warm-up, a timed call, or `other` (a cache-buster
    # or a cut-off form that did not run, and so was sent again).
    for c in calls:
        made[c["_call"]]["role"] = "timed" if c is not calls[0] else "warmup"
    row["call_log"] = made
    if cold_note:
        row["cold"] = False
        row["cold_reason"] = cold_note
    errors = [c for c in calls if c["error"]]
    if errors:
        # A query an extract refused failed: it has no time, so it is never
        # slow, and it was not answered live. Its reason leads the error.
        reason = extract_refusal(errors[0])
        text = str(errors[0]["error"])
        row.update(error=text if not reason or text.startswith(reason) else f"{reason}: {text}",
                   rows_sha=None, n_rows=None, median_ms=None)
        if reason:
            row["error_reason"] = reason
        return row
    timed = calls[1:]
    server = [c["executionTimeMs"] for c in timed if isinstance(c["executionTimeMs"], (int, float))]
    trip = [c["roundTripMs"] for c in timed]
    # An older server reports no executionTimeMs; the round trip stands in, and says so.
    ms = server if len(server) == len(timed) else trip
    shas = {rows_sha(c["rows"]) for c in calls}
    row.update(
        error=None,
        timing="server" if ms is server else "roundTrip",
        median_ms=round(statistics.median(ms), 1),
        max_ms=round(max(ms), 1),
        min_ms=round(min(ms), 1),
        round_trip_ms=round(statistics.median(trip), 1),
        served_from=sorted({c["servedFrom"] or "none" for c in timed}),
        # From the path report: what answered the last timed call, whether
        # every timed call was answered the same way, what was passed over
        # and why, and the query's shape.
        served_by=served_by(timed[-1].get("path")),
        served_by_stable=len({json.dumps(served_by(c.get("path")), sort_keys=True)
                              for c in timed}) == 1,
        skipped=skipped(timed[-1].get("path")),
        shape=shape(timed[-1].get("path")),
        query_cost_bytes=timed[-1]["queryCostBytes"],
        # Every call's bytes: a cold replay reads the same bytes on each call,
        # so a spread here means the query is not what was timed.
        cost_bytes_calls=[c.get("queryCostBytes") for c in timed],
        # Each timed call's id, in the same order. On BigQuery it is the job's
        # `query_id` label, so a reconcile can find the jobs these bytes came
        # from. The warm-up's id is apart: its bytes are not in the timing.
        correlation_ids=[c.get("queryCorrelationId") for c in timed],
        warmup_correlation_id=calls[0].get("queryCorrelationId"),
        rows_sha=rows_sha(calls[-1]["rows"]),
        rows_sha_digits=ROWS_SHA_DIGITS,
        n_rows=len(calls[-1]["rows"]),
        # The server's default row limit cut the result off: its hash is of
        # the first rows only, so compare() cannot say the answer held.
        rows_capped=next((c["rowsCapped"] for c in calls if c.get("rowsCapped")), None),
        # Different rows from the same query on the same model: the query is
        # not deterministic (a tie under a limit, an unordered nest), so a
        # changed hash against another replay is not evidence on its own.
        unstable_rows=len(shas) > 1,
    )
    # A server whose path report names no table but whose servedFrom says
    # extract: an extract answered it.
    if row["served_by"].get("kind") is None and "extract" in row["served_from"]:
        row["served_by"]["kind"] = "extract"
    # The router's own word on the source beats the regex on the query text,
    # which cannot read a named query or a persisted view's call.
    if row["shape"] and row["shape"].get("sourceName"):
        row["source"] = row["shape"]["sourceName"]
    # Under simulated materialization a query routed to a table is answered
    # live: the router's choice is real, the time is not the table's.
    row["table_time"] = table_time(row["served_by"])
    if row["table_time"] is False:
        row["timing"] = "live, not the table's (measuredOn: live): " + row["timing"]
    if bust:
        row["timing"] = "cold: " + row["timing"]
    else:
        if cold_note:
            row["timing"] = "not cold (no cache-buster compiled): " + row["timing"]
        row.update(result_cache(calls[0], timed, row))
    row["rows"] = calls[-1]["rows"][:ROWS_KEPT]
    return row


COLD_NONCE = format(int(__import__("time").time()), "x")


def cold_query(text: str, nonce: str) -> str:
    """`text` refined by a filter that is always true and differs per call, so
    a warehouse's result cache cannot answer it. The filter compares two equal
    string literals: it reads no column, so it changes neither the rows nor the
    bytes scanned. It can change which table answers (a rollup does not take
    it), so it is sent only to a query its warm-up showed answered live."""
    tag = re.sub(r"[^A-Za-z0-9-]", "-", nonce)
    return f"{text.rstrip()} + {{ where: 'cold-{tag}' = 'cold-{tag}' }}"


SOURCE_RUN = re.compile(r"^(\s*run:\s*)([A-Za-z_][\w.]*)(\s*->)", re.S)


def as_of_literal(ts: str) -> str:
    """A Malloy timestamp literal for an ISO time: `@2026-12-03 10:00:00`."""
    m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2})?))?(?:Z|[+-]00:?00)?", ts.strip())
    if not m:
        raise SystemExit(f"Invalid --as-of {ts!r}: expected an ISO date or time, such as 2026-12-03T10:00:00. "
                         f"Fix: --as-of <the candidate's build time>")
    return f"@{m.group(1)}" + (f" {m.group(2)}" if m.group(2) else "")


def quote_path(field: str) -> str:
    """`a.b` -> `` `a`.`b` ``, so a reserved word such as `timestamp` is read as a name.
    A segment already in backquotes is kept as written."""
    return ".".join(seg if seg.startswith("`") else f"`{seg}`" for seg in field.split("."))


def apply_as_of(queries: list[dict[str, Any]], ts: str | None, fields: list[str]) -> None:
    """With an --as-of time, each query on a source a --time-field names is
    cut off at that time, so the rows a growing log added since are not read;
    `as_of` on the row says so, and `as_of_form` says how.

    A one-stage query (`run: <source> -> <view or {...}>`) is refined:
    `... + { where: <field> <= @ts }`. That keeps the query on the source it
    names, so a stored table or rollup of that source can still answer it.
    A longer pipeline cannot be refined that way (the filter would land on its
    last stage), so it is sent as `run: <source> extend { where: ... } -> ...`,
    which is a new source: no stored table answers it, and Publisher may refuse
    it where the source inherits a `where:`. A refined view that outputs a
    private field fails ("is private"), as the cold buster does, so a
    one-stage query also carries the extended form, which time_one falls
    back to when the refined one does not run. A query it cannot apply to at
    all is marked `as_of_not_applied`, and the summary counts those."""
    if not ts:
        return
    lit = as_of_literal(ts)
    by_source = {}
    for f in fields:
        src, _, field = f.partition("=")
        if not (src.strip() and field.strip()):
            raise SystemExit(f"Invalid --time-field {f!r}: expected SOURCE=FIELD. Fix: --time-field events=event_ts")
        by_source[src.strip()] = quote_path(field.strip())
    for q in queries:
        m = SOURCE_RUN.match(q["query"])
        field = by_source.get(m.group(2)) if m else None
        if not field:
            q["as_of_not_applied"] = True
            continue
        q["as_of"] = ts
        extended = SOURCE_RUN.sub(lambda m_: f"{m_.group(1)}{m_.group(2)} extend {{ where: {field} <= {lit} }}"
                                             f"{m_.group(3)}", q["query"], count=1)
        # The forms in the order tried, as COLD_FORMS: refine, else the source.
        q["as_of_forms"] = ([("refine", f"{q['query'].rstrip()} + {{ where: {field} <= {lit} }}")]
                            if "->" not in q["query"][m.end():] else []) + [("extend", extended)]
        q["as_of_form"], q["sent"] = q["as_of_forms"][0]


def cold_source(text: str, nonce: str) -> str:
    """`run: <source> -> ...` with the always-true filter on the source
    instead of on the view, so the view is not refined (a refined view that
    outputs a private field fails). The text unchanged when the query is not
    that shape."""
    tag = re.sub(r"[^A-Za-z0-9-]", "-", nonce)
    return SOURCE_RUN.sub(lambda m: f"{m.group(1)}{m.group(2)} extend {{ where: 'cold-{tag}' = "
                                    f"'cold-{tag}' }}{m.group(3)}", text, count=1)


# The cache-busters, in the order tried: refine the query, else filter the
# source it runs on.
COLD_FORMS = (cold_query, cold_source)


def result_cache(first: dict[str, Any], timed: list[dict[str, Any]],
                 row: dict[str, Any]) -> dict[str, Any]:
    """What to change in a row when a warehouse's result cache answered calls.

    BigQuery keeps a query's result for a day and serves an identical query from
    it, reading 0 bytes. Then the warm-up is the only call that ran the query:
    when it read bytes and every timed call read none, the warm-up's time and
    bytes are the query's, and the timed calls' median is kept as
    `cached_median_ms`. When the warm-up read none either, an earlier call
    (another replay, or production) left the result, so no call here timed the
    query: the row says so, and its time is the cache's.
    """
    fb = first.get("queryCostBytes")
    tb = [c.get("queryCostBytes") for c in timed]
    if not all(b == 0 for b in tb) or (row.get("served_by") or {}).get("kind") != "live":
        return {}
    if isinstance(fb, (int, float)) and fb > 0:
        ft = first.get("executionTimeMs")
        ft = ft if isinstance(ft, (int, float)) else first.get("roundTripMs")
        return {"timing": "first call (the result cache answered the rest)",
                "cached_median_ms": row["median_ms"], "median_ms": round(ft, 1),
                "max_ms": round(ft, 1), "min_ms": round(ft, 1), "query_cost_bytes": fb,
                "result_cache": "repeats"}
    if fb == 0:
        return {"result_cache": "every call"}
    return {}


def materialization_mode(mat: dict[str, Any], rows: list[dict[str, Any]]) -> str | None:
    """How the package's tables came to be: `simulated`, `local`, `published`
    (`MaterializationMode`). From the package's status when it says, else from
    the path reports; None when neither does (no table, or an older server)."""
    if mat.get("mode"):
        return mat["mode"]
    modes = {(r.get("served_by") or {}).get("mode") for r in rows if not r.get("error")} - {None}
    return "simulated" if "simulated" in modes else (modes.pop() if len(modes) == 1 else None)


def percentile(xs: list[float], p: float) -> float | None:
    """rules.percentile, to a tenth of a millisecond."""
    v = rules.percentile(xs, p)
    return None if v is None else round(v, 1)


def bytes_total(rows: list[dict[str, Any]], weighted: bool) -> float | None:
    """The bytes the reported queries read (by count when `weighted`), or
    None when no query reported its bytes."""
    got = [(r["query_cost_bytes"], r.get("count") or 1) for r in rows
           if isinstance(r.get("query_cost_bytes"), (int, float))]
    return sum(b * (c if weighted else 1) for b, c in got) if got else None




def summarize(rows: list[dict[str, Any]], budget_ms: int | None) -> dict[str, Any]:
    ok = [r for r in rows if not r.get("error")]
    med = [r["median_ms"] for r in ok]
    by_source: dict[str, dict[str, Any]] = {}
    for r in ok:
        s = by_source.setdefault(r.get("source") or "(other)", {"queries": 0, "total_ms": 0.0,
                                                               "slow": 0})
        s["queries"] += 1
        s["total_ms"] = round(s["total_ms"] + r["median_ms"], 1)
        # What the source costs the people using it: each query's time by how
        # often it ran. Equal to total_ms when no query carries a count.
        s["weighted_ms"] = round(s.get("weighted_ms", 0.0) + r["median_ms"] * (r.get("count") or 1), 1)
        s["slow"] += bool(r.get("slow"))
        # Time a table could still save: only queries no table answered.
        s.setdefault("live_weighted_ms", 0.0)
        if (r.get("served_by") or {}).get("kind") == "live":
            s["live_weighted_ms"] = round(s["live_weighted_ms"]
                                          + r["median_ms"] * (r.get("count") or 1), 1)
    kinds = [(r.get("served_by") or {}).get("kind") for r in ok]
    return {
        "queries": len(rows),
        "errors": len(rows) - len(ok),
        "p50_ms": percentile(med, 0.5),
        "p95_ms": percentile(med, 0.95),
        "max_ms": max(med) if med else None,
        "total_ms": round(sum(med), 1) if med else None,
        "weighted_ms": round(sum(r["median_ms"] * (r.get("count") or 1) for r in ok), 1)
        if ok else None,
        "budget_ms": budget_ms,
        "slow": sorted(r["qid"] for r in ok if r.get("slow")),
        # Queries the lake answered: an extract, or a storage= table on an
        # older server. A table in the warehouse is in `answered_by`.
        "served_from_storage": sum(1 for r in ok
                                   if any(f in rules.LAKE_TIERS for f in r["served_from"])),
        # From the path report. `unknown` is a server with no path report.
        "answered_by": {k or "unknown": kinds.count(k) for k in sorted(set(kinds), key=str)},
        "live_fallback": sorted(r["qid"] for r in ok if "live_fallback" in r["served_from"]),
        # Queries an extract refused (EXTRACT_*), by reason: failed, never
        # slow and never live.
        "extract_refused": {k: sorted(r["qid"] for r in rows if r.get("error_reason") == k)
                            for k in EXTRACT_REASONS if any(r.get("error_reason") == k for r in rows)},
        # The oldest data an extract answered with, when any did.
        "extract_data_as_of": min((r["served_by"]["dataAsOf"] for r in ok
                                   if (r.get("served_by") or {}).get("dataAsOf")), default=None),
        # Routed to a table but timed on live (a simulated table): which table
        # would answer is known, how fast it would be is not.
        "table_not_timed": sorted(r["qid"] for r in ok if r.get("table_time") is False),
        "unstable_rows": sorted(r["qid"] for r in ok if r.get("unstable_rows")),
        # Under --cold, queries no cache-buster compiled for, timed as written.
        "not_cold": sorted(r["qid"] for r in ok if r.get("cold") is False),
        # Under --as-of, queries the cutoff could not be applied to (no time
        # field named for their source): their rows can still move.
        "as_of_not_applied": sorted(r["qid"] for r in rows if r.get("as_of_not_applied")),
        # Queries cut off by extending their source: a stored table of that
        # source cannot answer them, so their time is the live query's.
        "as_of_extended": sorted(r["qid"] for r in rows if r.get("as_of_form") == "extend"),
        # Queries a warehouse result cache answered on every call: their time
        # is the cache's, not the query's.
        "cached_every_call": sorted(r["qid"] for r in ok if r.get("result_cache") == "every call"),
        "timed_first_call": sum(1 for r in ok if r.get("result_cache") == "repeats"),
        # Bytes read, over the queries whose bytes the server reported. A
        # null is "not reported", never 0: a host older than 0.18.12 behind a proxy reports none.
        # None when no query reported any, and `cost_bytes_unreported`
        # counts the queries left out, so a partial sum is never the whole.
        "cost_bytes": bytes_total(ok, weighted=False),
        # Bytes scanned by the workload as it runs: each query's bytes by how
        # often it ran. What a warehouse billed by bytes charges, before its
        # result cache answers repeats.
        "weighted_cost_bytes": bytes_total(ok, weighted=True),
        "cost_bytes_unreported": sum(1 for r in ok if r.get("query_cost_bytes") is None),
        # Each query's time by how often each surface ran it, when the
        # workload says which surface (a dashboard, an agent) asked.
        "by_surface": rules.by_surface(ok),
        "by_source": dict(sorted(by_source.items(), key=lambda kv: -kv[1]["total_ms"])),
    }


def build_summary(builds: list[dict[str, Any]] | None) -> dict[str, Any] | None:
    """What the tables these queries read cost to build, summed. None when the
    package has no built table.

    This is the other side of a speed edit: a persisted source makes reads
    faster and costs a build every refresh. A total is null when no table
    reported that measure, and `unreported` counts the tables that did not, so
    a sum over some of them is never read as the whole.
    """
    if not builds:
        return None

    def total(key: str) -> tuple[float | None, int]:
        got = [b[key] for b in builds if b.get(key) is not None]
        return (sum(got) if got else None), len(builds) - len(got)
    ms, no_ms = total("buildMs")
    by, no_by = total("scannedBytes")
    rows, _ = total("rows")
    # One entry per table, never keyed by source: two tables of one source
    # (two rollups at different grains) are two entries.
    return {"tables": len(builds), "build_ms": ms, "scanned_bytes": by, "rows": rows,
            "unreported": {"build_ms": no_ms, "scanned_bytes": no_by},
            "each": [{"source": b.get("source"), "table": b.get("table"), "build_ms": b.get("buildMs"),
                      "scanned_bytes": b.get("scannedBytes"), "rows": b.get("rows")} for b in builds]}


def fmt_build(b: dict[str, Any] | None, before: dict[str, Any] | None = None) -> list[str]:
    """The build line of a replay's report, with the baseline's beside it."""
    if not b and not before:
        return []

    def said(x: dict[str, Any] | None) -> str:
        if not x:
            return "no built table"
        ms = "not reported" if x["build_ms"] is None else f"{x['build_ms']:g} ms"
        by = "" if x["scanned_bytes"] is None else f", {x['scanned_bytes']:g} bytes scanned"
        part = x["unreported"]["build_ms"]
        return (f"{x['tables']} table(s), {ms} to build{by}"
                + (f" ({part} did not report a build time)" if part and x["build_ms"] is not None
                   else ""))
    return [f"  build cost: {said(b)}" + (f"   (baseline: {said(before)})"
                                         if before is not None or b is None else "")]


# --------------------------------------------------------------------------- comparison

def source_rows(a: argparse.Namespace, rows: list[dict[str, Any]],
                version: str | None, calls: dict[str, Any] | None = None) -> dict[str, int | None]:
    """How many rows each source the replay read holds, as this replay's
    queries saw it: one `count()` per source. A stored copy of a source
    answers it from its table, so the count is the data as of its build; a
    live source answers from the data now. Two replays whose counts differ
    read different data (`data_moved`). None for a source that could not be
    counted (a given it requires, a refusal): nothing is assumed about it.

    Under --as-of, a source with a --time-field is counted with the same
    cutoff its queries read (`as_of` in its call), so a stored copy built
    after the cutoff and the live source count the same rows. Uncut, the
    live count also held rows written after the copy's build, and read as
    rows the copy had lost."""
    ts = getattr(a, "as_of", None)
    fields: dict[str, str] = {}
    for f in getattr(a, "time_field", None) or []:
        src_, _, field_ = f.partition("=")
        if src_.strip() and field_.strip():
            fields[src_.strip()] = quote_path(field_.strip())
    model_of: dict[str, str] = {}
    for r in rows:
        src = r.get("source")
        if src and r.get("modelPath") and not r.get("error"):
            model_of.setdefault(src, r["modelPath"])
    out: dict[str, int | None] = {}
    for src, model in sorted(model_of.items()):
        start = utc_now()
        cut = ts if ts and src in fields else None
        got = publisher_rest.timed_query(a.publisher, a.environment, a.package, model,
                                         count_query(src, fields.get(src), cut), timeout=a.timeout,
                                         version=version)
        if calls is not None:
            # Each count is a warehouse job too: when it ran, so a reconcile
            # can tell it from the replay's own queries.
            calls[src] = {"start": start, "end": utc_now(), "modelPath": model,
                          "error": bool(got.get("error")), "as_of": cut}
        first = (got.get("rows") or [None])[0]
        n = first.get("rows__") if isinstance(first, dict) and not got.get("error") else None
        out[src] = int(n) if isinstance(n, (int, float)) else None
    return out


def count_query(src: str, field: str | None = None, ts: str | None = None) -> str:
    """The query source_rows counts a source with: with a time field and an
    --as-of time, only the rows at or before it, as apply_as_of cuts a query."""
    if field and ts:
        return f"run: {src} -> {{ where: {field} <= {as_of_literal(ts)}\n  aggregate: rows__ is count() }}"
    return f"run: {src} -> {{ aggregate: rows__ is count() }}"


def data_moved(before: dict[str, Any] | None, after: dict[str, Any] | None) -> dict[str, list[int]]:
    """The sources whose row count differs between two replays, each with
    its count then and now. A source either replay could not count is not
    here: with nothing known, a changed answer still blocks."""
    out = {}
    for src, n in (after or {}).items():
        was = (before or {}).get(src)
        if n is not None and was is not None and n != was:
            out[src] = [was, n]
    return out


def complete_rows(r: dict[str, Any]) -> bool:
    """Whether a replay row kept every row its query returned."""
    return isinstance(r.get("rows"), list) and r.get("n_rows") == len(r["rows"])


def same_sha(a: dict[str, Any], b: dict[str, Any]) -> bool | None:
    """Whether two replay rows hash to the same rows, or None when their hashes
    cannot say: made at different precisions (a replay from before
    ROWS_SHA_DIGITS) with the rows not both kept whole to hash again."""
    if a.get("rows_sha_digits") == b.get("rows_sha_digits"):
        return a["rows_sha"] == b["rows_sha"]
    if complete_rows(a) and complete_rows(b):
        return rows_sha(a["rows"]) == rows_sha(b["rows"])
    return None


def compare(old: list[dict[str, Any]], new: list[dict[str, Any]], band: float,
            min_delta_ms: float = DEFAULT_MIN_DELTA_MS,
            moved: dict[str, list[int]] | None = None,
            expected: set[str] | None = None,
            touched: set[str] | None = None,
            rewritten: set[str] | None = None) -> dict[str, Any]:
    """Query-by-query comparison of two replays.

    Only a query with the same text and givens in both is compared, and a
    query in `rewritten`: one whose caller the candidate rewrote on purpose
    (an ad hoc query that now calls a stored named query or view by name,
    improve-latency.md, "Rewriting callers"). Its new text must return the
    old text's rows, and its time is compared like any other's; it is listed
    under `rewritten`. Rows first:
    a query whose rows changed, or that ran before and errors now, blocks. So
    does a query the old replay ran and the new one did not (`missing`), unless
    the new replay was narrowed on purpose: `expected` is then the qids it set
    out to run, and only those count as missing. Rows are compared on `old`'s
    rows as well as its hash, so load them (load_rows) for a stored replay.
    Speed second, only over queries whose rows held and whose time is the
    query's: faster or slower when the median moved by more than `band` of the
    old median AND by more than `min_delta_ms`. A query no call timed (a table
    timed on live under simulation, or a result cache that answered every
    call, on either side) is `not_timed`.

    `moved` names the sources whose data differs between the two replays
    (data_moved). A stored table holds its source as of its build, so on such
    a source different rows say the data moved, not that the answer changed:
    the query is listed under `data_moved`, does not block, and is still
    timed. It is undecided, not passed: replay both on the same data to settle.

    A result the server's default row limit cut off, on either side, cannot
    show its answer held. It blocks (`rows_capped`) when its source is one of
    `touched`, the sources the edit changed, or when a table answered it on
    either side. Any other is listed as `rows_capped_untouched`, unverified and
    not blocking: an edit that did not touch its source did not change its
    rows. With `touched` None, every cut result blocks.
    """
    A = {r["qid"]: r for r in old}
    B = {r["qid"]: r for r in new}
    moved = moved or {}
    out: dict[str, Any] = {"compared": 0, "rows_changed": [], "broke": [], "fixed": [],
                           "missing": sorted(q for q in set(A) - set(B) if expected is None or q in expected),
                           "added": sorted(set(B) - set(A)), "rows_unverifiable": [],
                           "query_changed": [], "rewritten": [], "unstable": [], "not_timed": [],
                           "data_moved": [], "moved_sources": moved, "within_float_tolerance": [], "faster": [],
                           "slower": [],
                           "within_band": 0, "band": band, "min_delta_ms": min_delta_ms}
    tot_a = tot_b = 0.0
    for qid in sorted(set(A) & set(B)):
        a, b = A[qid], B[qid]
        if (a.get("query"), a.get("givens")) != (b.get("query"), b.get("givens")):
            if qid not in (rewritten or set()) or a.get("givens") != b.get("givens"):
                out["query_changed"].append(qid)
                continue
            out["rewritten"].append(qid)
        if a.get("error") and b.get("error"):
            continue
        if b.get("error"):
            out["broke"].append(qid)
            continue
        if a.get("error"):
            out["fixed"].append(qid)
            continue
        if a.get("rows_capped") or b.get("rows_capped"):
            # Only the first rows came back, on one side or both: the same
            # hash over them says nothing about the rest.
            by_table = any((x.get("served_by") or {}).get("kind") not in (None, "live") for x in (a, b))
            # Both sides' sources: a rewritten query can read a new source
            # where the old text read one the edit touched.
            if touched is None or touched & {a.get("source"), b.get("source")} or by_table:
                out["compared"] += 1
                out["rows_unverifiable"].append(qid)
                out.setdefault("rows_capped", []).append(qid)
            else:
                out.setdefault("rows_capped_untouched", []).append(qid)
            continue
        out["compared"] += 1
        same = same_sha(a, b)
        if not same and complete_rows(a) and complete_rows(b) \
                and rows_close(a["rows"], b["rows"]):
            out["within_float_tolerance"].append(qid)
        elif same is None:
            # Hashed at another precision and too many rows kept to hash again.
            out["rows_unverifiable"].append(qid)
            continue
        elif not same:
            if a.get("unstable_rows") or b.get("unstable_rows"):
                out["unstable"].append(qid)
                continue
            if (b.get("source") or a.get("source")) not in moved:
                out["rows_changed"].append(qid)
                continue
            out["data_moved"].append(qid)
        if a.get("table_time") is False or b.get("table_time") is False \
                or "every call" in (a.get("result_cache"), b.get("result_cache")):
            # A table that was routed to but timed on live, or a query the
            # result cache answered on every call: its speed was never
            # measured, so it is neither faster nor slower.
            out["not_timed"].append(qid)
            continue
        tot_a += a["median_ms"]
        tot_b += b["median_ms"]
        delta = b["median_ms"] - a["median_ms"]
        ratio = b["median_ms"] / a["median_ms"] if a["median_ms"] else None
        entry = {"qid": qid, "before_ms": a["median_ms"], "after_ms": b["median_ms"],
                 "ratio": round(ratio, 3) if ratio is not None else None}
        if abs(delta) > min_delta_ms and ratio is not None and abs(ratio - 1) > out.get("swing", 0):
            out["swing"], out["swing_qid"] = round(abs(ratio - 1), 3), qid
        if abs(delta) <= min_delta_ms or ratio is None or abs(ratio - 1) <= band:
            out["within_band"] += 1
        elif delta < 0:
            out["faster"].append(entry)
        else:
            out["slower"].append(entry)
    out["total_before_ms"] = round(tot_a, 1)
    out["total_after_ms"] = round(tot_b, 1)
    out["total_ratio"] = round(tot_b / tot_a, 3) if tot_a else None
    # Nothing compared is no evidence that the answers held.
    out["blocked"] = bool(out["rows_changed"] or out["broke"] or out["missing"]
                          or out["rows_unverifiable"] or not out["compared"])
    return out


def load_rows(run: pathlib.Path, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A stored replay's rows put back on its result rows. results.jsonl holds
    the hash and rows/<qid>.json the rows: without them compare() could only
    read the hash, and the float tolerance check never ran against a baseline."""
    for r in rows:
        f = run / "rows" / f"{r.get('qid')}.json"
        if "rows" not in r and f.is_file():
            try:
                r["rows"] = json.loads(f.read_text())
            except ValueError:
                pass
    return rows


def fmt_compare(c: dict[str, Any], before: str, after: str) -> list[str]:
    lines = [f"\nspeed: {after} vs {before}, over {c['compared']} queries with the same text "
             f"(band {c['band']:.0%}, ignoring changes under {c['min_delta_ms']:g} ms)"]
    if c["rows_changed"] or c["broke"]:
        lines.append("  BLOCKED: a speed change must not change an answer.")
        for q in c["rows_changed"]:
            lines.append(f"    rows changed  {q}")
        for q in c["broke"]:
            lines.append(f"    now errors    {q}")
        lines.append("  Judge each changed query against its golden before accepting anything.")
    if c.get("missing"):
        lines.append(f"  BLOCKED: {len(c['missing'])} queries {before} ran were not run here, so their "
                     f"answers were never checked: {', '.join(c['missing'][:12])}. Fix: replay the same "
                     f"queries (--from {before}), or narrow with --only or --slice to leave them out "
                     f"on purpose")
    capped = c.get("rows_capped") or []
    hashed = [q for q in c.get("rows_unverifiable") or [] if q not in capped]
    if capped:
        lines.append(f"  BLOCKED: the server's default row limit cut these results off, so whether their "
                     f"answers held cannot be checked: {', '.join(capped[:12])}. Fix: give each query a "
                     f"`limit:` above its row count, or start both servers with a higher "
                     f"--query-default-row-limit, and replay both")
    if c.get("rows_capped_untouched"):
        lines.append(f"  not verified, not blocking: the server's default row limit cut these results off, "
                     f"and the edit touched none of their sources: "
                     f"{', '.join(c['rows_capped_untouched'][:12])}")
    if hashed:
        lines.append(f"  BLOCKED: {before} hashed its rows at another precision and kept too few rows to "
                     f"hash again, so these answers cannot be checked: {', '.join(hashed[:12])}. "
                     f"Fix: replay the baseline again")
    if not c["compared"]:
        lines.append(f"  BLOCKED: no query ran without error in both {before} and this replay with the "
                     f"same text, so no answer was checked. Fix: replay the same queries (--from "
                     f"{before}) against a server that answers them")
    if c.get("added"):
        lines.append(f"  not compared, new in this replay: {', '.join(c['added'][:12])}")
    for q in c["unstable"]:
        lines.append(f"  rows differ, but the query is not deterministic: {q}")
    if c.get("data_moved"):
        said = "; ".join(f"{s} held {n[0]:,} rows then and {n[1]:,} now"
                         for s, n in sorted((c.get("moved_sources") or {}).items()))
        lines.append(f"  rows differ on {len(c['data_moved'])} queries whose source's data moved between "
                     f"the two replays ({said}): not a changed answer, and not a confirmed one. A stored "
                     f"table holds its source as of its build. To settle, replay the baseline and this "
                     f"model at the same time, right after a refresh: {', '.join(c['data_moved'])}")
    if c.get("rewritten"):
        lines.append(f"  compared across a rewrite of the caller (rows must match the old text's): "
                     f"{', '.join(c['rewritten'])}")
    if c["query_changed"]:
        lines.append(f"  not compared, query text changed: {', '.join(c['query_changed'])}")
    if c.get("not_timed"):
        lines.append(f"  speed not compared, no call timed the query (a table timed on live under "
                     f"simulation, or the result cache answered every call): {', '.join(c['not_timed'])}")
    for label, xs in (("faster", c["faster"]), ("slower", c["slower"])):
        for e in xs:
            lines.append(f"  {label:7s} {e['qid'][:44]:44s} {e['before_ms']:>9.1f} -> "
                         f"{e['after_ms']:>9.1f} ms  x{e['ratio']}")
    timed = len(c["faster"]) + len(c["slower"]) + c["within_band"]
    if not timed:
        lines.append("  no query kept its rows and ran in both, so speed was not compared")
        return lines
    if c.get("sameVersion") and c.get("swing") is not None:
        lines.append(f"  the same package version both times, so this is noise: the largest "
                     f"move is {c['swing']:.0%} ({c['swing_qid']}). Set [performance] "
                     f"latency_band at least that high"
                     + (f"; it is {c['band']:.0%}" if c["swing"] > c["band"] else ""))
    lines.append(f"  {len(c['faster'])} faster, {len(c['slower'])} slower, "
                 f"{c['within_band']} within the band; total {c['total_before_ms']} -> "
                 f"{c['total_after_ms']} ms" + (f" (x{c['total_ratio']})" if c["total_ratio"] else ""))
    return lines


# --------------------------------------------------------------------------- run

def resolve(a: argparse.Namespace) -> config.Config:
    cfg = config.load(a.set_dir)
    a.environment = cfg.need(a.environment, "model", "environment", "--environment")
    a.package = cfg.need(a.package, "model", "package", "--package")
    a.publisher = a.publisher or cfg.model_publisher()
    a.repeats = a.repeats or cfg.get("performance", "repeats")
    a.band = a.latency_band or cfg.get("performance", "latency_band")
    a.budget_ms = a.budget_ms or cfg.get("performance", "budget_ms")
    runs = cfg.workdir() / "runs"
    if bool(a.from_run) == bool(a.queries):
        raise SystemExit("Invalid arguments: expected exactly one of --from <run> and "
                         "--queries <file>. Fix: --from for an eval run's or a replay's "
                         "queries, --queries for a file of logged ones")
    if a.from_run:
        a.from_run = run_path(runs, a.from_run, "--from")
    elif not a.queries.is_file():
        raise SystemExit(f"no workload file at {a.queries}")
    if a.baseline:
        a.baseline = run_path(runs, a.baseline, "--baseline")
    if a.out is None:
        a.label = a.label or rb.next_run_label(runs / "_", cfg.set_name, "perf")
        a.out = runs / a.label
    a.label = a.label or a.out.name
    return cfg


def run_path(runs: pathlib.Path, name: str, flag: str) -> pathlib.Path:
    """A run label under the set's workdir, or a path to a run directory."""
    p = pathlib.Path(name).expanduser()
    p = p if p.is_dir() else runs / name
    if not (p / "run.json").is_file():
        raise SystemExit(f"Invalid {flag} {name!r}: expected a run label under {runs} or a run "
                         f"directory holding run.json. Fix: python3 eval.py runs --set <set-dir>")
    return p


def served_sha(a: argparse.Namespace) -> str | None:
    """The server's `sourceContentSha` for the package, or None."""
    try:
        return publisher_rest.package_identity(a.publisher, a.environment, a.package).get("sourceContentSha")
    except Exception:  # noqa: BLE001 -- a pin it cannot read is left out, not fatal
        return None


def pin_version(a: argparse.Namespace) -> dict[str, Any] | None:
    """The version every request names. REST pins it, so nothing has to be `latest`."""
    pv = package_version(a.publisher, a.environment, a.package)
    if not a.target_version:
        if not pv.get("id"):
            # An unversioned package: record the version its publisher.json
            # names, as an answer run does, so `versions` can tell edits apart.
            base = rb.base_version(rb.served_package_dir(a.publisher, a.environment, a.package))
            return ({"id": None, "contentHash": pv.get("contentHash"), "latest": None,
                     "served": "publisher", "baseVersion": base} if base else None)
        return {"id": pv["id"], "contentHash": pv.get("contentHash"), "latest": True,
                "served": "publisher", "pinned": True}
    held = {v.get("id"): v for v in package_versions(a.publisher, a.environment, a.package)}
    if not held:
        # The server lists no versions (a host whose data plane answers the
        # listing with 501 still pins `versionId` on every query). Pin it
        # unchecked: a version it does not hold fails each query by name.
        print(f"  note: '{a.package}' lists no versions here; pinning versionId={a.target_version} "
              f"unchecked.", file=sys.stderr)
        return {"id": a.target_version, "contentHash": None, "latest": None,
                "served": "publisher", "pinned": True, "listed": False}
    if a.target_version not in held:
        raise SystemExit(
            f"Invalid --target-version on '{a.package}': expected a published version, got "
            f"{a.target_version}; the server holds {', '.join(sorted(filter(None, held))) or 'none'}. "
            f"Fix: publish it (POST /api/v0/environments/{a.environment}/packages), or pass one "
            f"of those.")
    v = held[a.target_version]
    return {"id": a.target_version, "contentHash": v.get("contentHash"),
            "latest": bool(v.get("latest")), "served": "publisher", "pinned": True}


def served_models(a: argparse.Namespace) -> set[str] | None:
    """The model paths the server serves for the package, or None when the
    list cannot be read (then no query is left out for its model)."""
    try:
        return set(publisher_rest.model_paths(a.publisher, a.environment, a.package,
                                              getattr(a, "target_version", None)))
    except Exception:  # noqa: BLE001 -- unknown is not "gone"
        return None


def model_exports(a: argparse.Namespace, path: str) -> set[str] | None:
    """The source names a served model exports, or None when they cannot be
    read."""
    try:
        import urllib.parse
        d = publisher_rest.get_json(a.publisher, f"api/v0/environments/{urllib.parse.quote(a.environment)}"
                                                 f"/packages/{urllib.parse.quote(a.package)}/models/"
                                                 f"{urllib.parse.quote(path, safe='')}")
    except Exception:  # noqa: BLE001
        return None
    srcs = (d or {}).get("sources") if isinstance(d, dict) else None
    return {s.get("name") for s in srcs if isinstance(s, dict) and s.get("name")} if isinstance(srcs, list) else None


def notebook_text(a: argparse.Namespace, cfg: config.Config, path: str) -> str | None:
    """A notebook's text: from the model's directory on disk when the set
    names one, else as the server serves it."""
    repo = cfg.get("model", "repo")
    if repo and (pathlib.Path(repo) / path).is_file():
        return (pathlib.Path(repo) / path).read_text()
    try:
        return publisher_rest.package_models(a.publisher, a.environment, a.package, [path]).get(path)
    except Exception:  # noqa: BLE001
        return None


def unauthorized(publisher: str) -> str:
    """What a 401 means here: the token, which is read only from
    EVAL_PUBLISHER_TOKEN (publisher_rest.auth_headers), is missing or is not
    one that host takes."""
    host = urllib.parse.urlsplit(publisher).netloc or publisher
    held = (" (one is set, and that host refused it)"
            if os.environ.get("EVAL_PUBLISHER_TOKEN") else "")
    return f"401 from {host}: set EVAL_PUBLISHER_TOKEN to a token for that host{held}"


def unlike_baseline(a: argparse.Namespace) -> str | None:
    """Why this replay cannot be compared with `--baseline`, or None. A
    baseline that did not finish (aborted, incomplete) cannot.

    A cold replay times the warehouse and a warm one may time its cache; two
    replays cut off at different `--as-of` times read different rows. Either
    difference reads as a speed change, or a changed answer, that no edit made.
    A setting the baseline never recorded is not counted as different."""
    try:
        was = json.loads((a.baseline / "run.json").read_text())
    except (OSError, ValueError):
        return None
    if was.get("status") not in (None, "complete"):
        return (f"Invalid --baseline {a.baseline.name}: its status is {was.get('status')!r}, not "
                f"complete, so some of its queries were never timed or checked. Fix: name a "
                f"complete replay, or replay the baseline again")
    now = {"cold": getattr(a, "cold", False) is True, "asOf": getattr(a, "as_of", None)}
    flags = {"cold": "--cold", "asOf": "--as-of"}
    moved = [f"{flags[k]} {was[k]!r} there and {v!r} here" for k, v in now.items()
             if k in was and was[k] != v]
    if not moved:
        return None
    return (f"Invalid --baseline {a.baseline.name}: it was replayed with other settings "
            f"({'; '.join(moved)}), so a difference would be the setting, not the edit. "
            f"Fix: replay with the baseline's settings, or replay the baseline again with these")


def replay(a: argparse.Namespace, cfg: config.Config) -> int:
    held = [f for f in ("run.json", "results.jsonl") if (a.out / f).exists()]
    if held:
        raise SystemExit(f"{a.out} already holds a run ({', '.join(held)}). "
                         "Fix: pass a new --label or --out.")
    if a.baseline and unlike_baseline(a):
        raise SystemExit(unlike_baseline(a))
    # Before anything is timed: a stale package answers from an older model,
    # so its times and rows would be put down to the files on disk.
    served_model = model_status(a.publisher, a.environment, a.package)
    if served_model.get("stale"):
        if not getattr(a, "allow_stale", False):
            raise SystemExit(stale_refusal(a.publisher, a.environment, a.package, served_model))
        served_model["allowed"] = True
        print(f"! {a.package} is served stale (--allow-stale): these times are the old model's. "
              f"The server says: {served_model.get('message')}", flush=True)
    if a.queries:
        default_model = a.model_path or cfg.set_meta.get("targetModelPath")
        queries = workload(a.queries, default_model)
        origin = a.queries
        queries, dropped = resolve_models(queries, served_models(a), lambda p: notebook_text(a, cfg, p),
                                          lambda p: model_exports(a, p))
        if dropped["remapped"]:
            print(f"! remapped {len(dropped['remapped'])} queries whose logged model {a.package} no longer "
                  f"serves to {fallback_model(served_models(a) or set())}, which exports their source: "
                  f"{', '.join(dropped['remapped'][:8])}", flush=True)
        if dropped["notebook"]:
            print(f"! left out {len(dropped['notebook'])} queries logged against a notebook that imports no "
                  f"one model, so the model they read is not known: {', '.join(dropped['notebook'][:8])}",
                  flush=True)
        if dropped["gone"]:
            print(f"! left out {len(dropped['gone'])} queries whose model {a.package} no longer serves "
                  f"(renamed or deleted since they were logged): {', '.join(dropped['gone'][:8])}",
                  flush=True)
    else:
        src_meta = json.loads((a.from_run / "run.json").read_text())
        default_model = (a.model_path or src_meta.get("modelPath")
                         or cfg.set_meta.get("targetModelPath"))
        queries = queries_from(a.from_run, default_model)
        origin = a.from_run
    apply_as_of(queries, getattr(a, "as_of", None), getattr(a, "time_field", None) or [])
    picked = None
    if a.slice or a.tag:
        picked = slices.narrow(a, a.set_dir, ledger.read_cases(a.set_dir),
                               joined=False)
    if a.only:
        queries = [q for q in queries if q["qid"] in set(a.only)]
    if not queries:
        raise SystemExit(f"{origin}: no passing case with a query to replay"
                         + (" in this slice." if a.only else "."))
    missing = [q["qid"] for q in queries if not q.get("modelPath")]
    if missing:
        raise SystemExit(f"no model path for {', '.join(missing)}. Fix: --model-path <file>.malloy")
    tags = {c.get("qid"): c.get("tags") or [] for c in (
        ledger.read_cases(a.set_dir) if (a.set_dir / "cases.jsonl").is_file() else [])}
    version = pin_version(a)
    vid = version["id"] if version else None
    mat = materialization_state(a.publisher, a.environment, a.package, vid)
    ext = set(mat.get("extractSources") or [])
    stored = [s for s in mat.get("persistSources") or [] if s not in ext]
    if stored and not mat.get("bound"):
        print(f"! {len(stored)} persisted source(s) and no bound table: every one "
              "computes live. Build first (malloy-pub materialize --wait) unless live is what "
              "you mean to measure.", flush=True)
    # An extract never answers live: one not bound refuses its queries.
    unbound = [x for x in mat.get("extracts") or [] if x.get("state") != "bound"]
    if unbound:
        print(f"! {len(unbound)} extract(s) not serving: "
              + ", ".join(f"{x.get('source')} {x.get('state')}"
                          + (f" (the server says: {x['problem']})" if x.get("problem") else "") for x in unbound)
              + ". An extract never answers live, so each query on one fails (EXTRACT_AWAITING_BUILD "
                "until it is built). Build first unless that refusal is what you mean to measure.",
              flush=True)
    a.out.mkdir(parents=True, exist_ok=True)
    started = ledger.now()
    rows = []
    for i, q in enumerate(queries, 1):
        q["tags"] = tags.get(q["qid"], q.get("tags") or [])
        row = time_one(q, a, vid)
        row["slow"] = bool(a.budget_ms and row.get("median_ms") is not None
                           and row["median_ms"] > a.budget_ms)
        rows.append(row)
        print(f"[{a.label}] {i}/{len(queries)} {q['qid'][:40]:40s} "
              + (f"ERROR {row['error'][:60]}" if row.get("error")
                 else f"{row['median_ms']:>9.1f} ms" + ("  SLOW" if row["slow"] else "")),
              flush=True)

    summary = summarize(rows, a.budget_ms)
    summary["materialization_mode"] = materialization_mode(mat, rows)
    # A replay in which no query ran timed nothing. Marked complete, it became
    # the record the next replay compared with, and every query read as fixed.
    status = "aborted" if summary["errors"] == summary["queries"] else "complete"
    summary["build"] = build_summary(mat.get("builds"))
    # What each source held when this replay read it: a later replay compares
    # answers only where both read the same data.
    summary["source_rows_calls"] = {}
    summary["source_rows"] = source_rows(a, rows, vid, summary["source_rows_calls"])
    if a.baseline:
        base_rows = load_rows(a.baseline, ledger.read_jsonl(a.baseline / "results.jsonl"))
        try:
            base_summary = json.loads((a.baseline / "summary.json").read_text())
        except (OSError, ValueError):
            base_summary = {}
        summary["compare"] = {"baseline": a.baseline.name,
                              **compare(base_rows, rows, a.band, a.min_delta_ms,
                                        data_moved(base_summary.get("source_rows"),
                                                   summary["source_rows"]),
                                        {q["qid"] for q in queries} if (picked or a.only) else None,
                                        {s.strip() for s in a.touched.split(",") if s.strip()}
                                        if a.touched is not None else None,
                                        {s.strip() for s in (a.rewritten or "").split(",") if s.strip()})}
        before = base_summary.get("build")
        summary["compare"]["build_before"] = before
        try:
            was = json.loads((a.baseline / "run.json").read_text())
        except (OSError, ValueError):
            was = {}
        # Two replays of one package version, nothing changed between them:
        # how far they moved is this environment's noise, which the band
        # should be at least. A watched package keeps its version across an
        # edit, and a build changes what answers without an edit, so the
        # served content and the built tables must match too.
        sha = served_sha(a)
        summary["compare"]["sameVersion"] = bool(
            version and (was.get("package"), was.get("packageVersion")) == (a.package, version)
            and not (was.get("packageSha") and sha and was.get("packageSha") != sha)
            and before == summary.get("build"))
    else:
        sha = served_sha(a)
    answered = answering_version(a.publisher, a.environment, a.package)
    pins: dict[str, Any] = {
        "runId": a.out.name, "label": a.label, "target": "local", "answererModel": None,
        "phase": PHASE, "started": started, "status": status,
        "packageVersion": version, "fromRun": origin.name,
        # What the server says it served (a hash over every model file), so a
        # later run can tell the same model from another when no version
        # names it (an unversioned package has no contentHash).
        "packageSha": sha,
        "setName": cfg.set_meta.get("name") or cfg.set_name,
        "datasetVersion": cfg.set_meta.get("datasetVersion"),
        "datasetSha": ledger.dataset_sha(a.set_dir),
        "workloadSha": hashlib.sha256(pathlib.Path(a.queries).read_bytes()).hexdigest()
        if a.queries and pathlib.Path(a.queries).is_file() else None,
        "environment": a.environment, "package": a.package, "modelPath": default_model,
        "asOf": getattr(a, "as_of", None), "publisher": ledger.public_url(a.publisher),
        # The release that ran the queries: a null byte count from an older
        # server is traced to it here. Behind a proxy that is the host's
        # release (None when the host does not say), never the local one;
        # `publisherVersionOf` says which server it is.
        "publisherVersion": answered["version"], "publisherVersionOf": answered["of"],
        "localPublisherVersion": answered["local"], "repeats": a.repeats, "cold": getattr(a, "cold", False) is True, "budgetMs": a.budget_ms,
        # What GET /api/v0/status said of the package before anything was
        # timed (model_status): kept with the materialization state, the
        # other state read before the queries ran.
        "latencyBand": a.band, "materialization": {**mat, "modelStatus": served_model},
        "materializationMode": summary["materialization_mode"],
        "harnessVersion": ledger.skills_git_sha(),
    }
    # Pinned so a replay of part of the stored queries, or of a workload file,
    # is never taken for the record (run_index.not_a_record): the next replay
    # would time that subset or that one day's queries as the fixed workload.
    if picked or a.only:
        pins["slice"] = picked or {"name": "only", "qids": sorted(set(a.only))}
    if a.queries:
        pins["mode"] = "workload"
    (a.out / "run.json").write_text(json.dumps(ledger.run_config(**pins), indent=1) + "\n")
    (a.out / "rows").mkdir(exist_ok=True)
    for r in rows:
        (a.out / "rows" / f"{r['qid']}.json").write_text(json.dumps(r.pop("rows", []), indent=1,
                                                                    default=str))
    ledger.write_events(a.out / "results.jsonl", rows)
    (a.out / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")

    s = summary
    base = (version or {}).get("baseVersion")
    shown = vid or (f"{base} (unpublished)" if base else "working copy")
    print(f"\nquery replay of {origin.name}: {s['queries']} queries, {s['errors']} errors, "
          f"version {shown}")
    print(f"p50 {s['p50_ms']} ms   p95 {s['p95_ms']} ms   max {s['max_ms']} ms   "
          f"total {s['total_ms']} ms" + (f"   over {a.budget_ms} ms: {len(s['slow'])}"
                                         if a.budget_ms else ""))
    for src, v in list(s["by_source"].items())[:8]:
        print(f"  source {src:30s} {v['queries']:3d} queries  {v['total_ms']:>10.1f} ms"
              + (f"  {v['slow']} slow" if v["slow"] else ""))
    for name, v in (s.get("by_surface") or {}).items():
        print(f"  surface {name:29s} {v['queries']:3d} queries  {domains.runs_text(v['runs'], 6)} runs  "
              f"{v['weighted_ms']:>12.1f} ms weighted")
    if s["live_fallback"]:
        print(f"  live_fallback (the stored table was not used): {', '.join(s['live_fallback'])}")
    for reason, qids in (s.get("extract_refused") or {}).items():
        print(f"  {reason} (an extract refused it; failed, never answered live): {', '.join(qids)}")
    if s.get("extract_data_as_of"):
        print(f"  answered from extracts: the oldest data was as of {s['extract_data_as_of']}")
    if s["materialization_mode"] == "simulated":
        print(f"  the server simulates materialization: {len(s['table_not_timed'])} queries were "
              f"routed to a table that does not exist and answered live. Which table answers "
              f"each is exact; their times are live times, not the tables'. Build to time them.")
    if s.get("timed_first_call"):
        read = ("bytes read: not reported" if s.get("cost_bytes") is None
                else f"{s['cost_bytes'] / 1e9:.2f} GB read in all")
        print(f"  {s['timed_first_call']} queries timed by their first call: the warehouse's result "
              f"cache answered the repeats. {read}")
    if s.get("cached_every_call"):
        print(f"  {len(s['cached_every_call'])} queries were answered from the result cache on every "
              f"call, so their time is the cache's, not the query's. Replay queries the cache has not "
              f"seen (other filter values), or wait a day")
    if "compare" in s:
        print("\n".join(fmt_compare(s["compare"], a.baseline.name, a.label)))
    print("\n".join(fmt_build(s["build"], s.get("compare", {}).get("build_before")
                              if "compare" in s else None)))
    print(f"\nrun directory: {a.out}")
    if status == "aborted":
        print("! every query errored, so nothing was timed. The run is marked aborted: it is "
              "not a record and is not shared. Fix the first error above and replay again.")
        return 1
    return 1 if s.get("compare", {}).get("blocked") else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--from", dest="from_run", default=None,
                    help="the run whose queries to replay: an answer run (its passing cases) "
                         "or another query replay (the same queries). A label or a directory")
    ap.add_argument("--queries", type=pathlib.Path, default=None,
                    help="a workload file in place of --from: one JSON object per line with "
                         "`query`, and optionally `modelPath`, `givens`, `count` and `qid`. "
                         "For the queries people ran, taken from a host's logs")
    ap.add_argument("--baseline", default=None,
                    help="an earlier query replay to compare with, query by query")
    ap.add_argument("--touched", default=None, metavar="SOURCES",
                    help="the sources the edit changed, comma-separated. A result the server's "
                         "default row limit cut off blocks the comparison only on one of these "
                         "(or one a table answered); the rest are listed as unverified. "
                         "Default: every cut result blocks")
    ap.add_argument("--rewritten", default=None, metavar="QIDS",
                    help="with --baseline: the queries whose text the candidate rewrote on purpose "
                         "(a caller that now runs a stored named query or view by name), "
                         "comma-separated. Each is compared with the baseline's rows for its old "
                         "text, and timed; any other changed text is not compared")
    ap.add_argument("--label", default=None,
                    help="the run's name under <workdir>/runs. Default: <set>-perf-<nn>")
    ap.add_argument("--out", type=pathlib.Path, default=None)
    ap.add_argument("--environment", default=None)
    ap.add_argument("--package", default=None)
    ap.add_argument("--publisher", default=None, help="default: [model] in eval.toml")
    ap.add_argument("--model-path", default=None,
                    help="for a query with no recorded model path; default: the run's modelPath")
    ap.add_argument("--target-version", default=None,
                    help="a published version to pin on every request; default: latest")
    ap.add_argument("--repeats", type=int, default=None,
                    help="timed calls per query after one warm-up; default [performance] repeats, 5")
    ap.add_argument("--budget-ms", type=int, default=None,
                    help="mark a query slower than this; default [performance] budget_ms")
    ap.add_argument("--latency-band", type=float, default=None,
                    help="a change under this fraction is noise; default [performance] "
                         "latency_band, 0.2")
    ap.add_argument("--min-delta-ms", type=float, default=DEFAULT_MIN_DELTA_MS,
                    help="a change under this many ms is noise whatever its ratio")
    ap.add_argument("--only", action="append", default=None, metavar="QID")
    slices.add_arguments(ap)
    ap.add_argument("--timeout", type=int, default=300, help="seconds per query call")
    ap.add_argument("--as-of", default=None, metavar="TIMESTAMP",
                    help="replay as of this time (a candidate's build time): each query on a source "
                         "named by --time-field gets `where: <field> <= @TIMESTAMP` on that source, so "
                         "rows logged since do not read as a changed answer; the rest are counted")
    ap.add_argument("--time-field", action="append", default=[], metavar="SOURCE=FIELD",
                    help="with --as-of: a log-shaped source and its time field (repeatable)")
    ap.add_argument("--allow-stale", action="store_true",
                    help="time the package even when GET /api/v0/status says it is served stale "
                         "(its last reload failed, so it answers from an older model). Default: refuse")
    ap.add_argument("--cold", action="store_true",
                    help="refine every call with a filter that is always true and new each time, "
                         "so the warehouse's result cache answers none of them")
    a = ap.parse_args(argv)
    if a.repeats is not None and a.repeats < 1:
        raise SystemExit("Invalid --repeats: expected 1 or more. Fix: --repeats 5")
    try:
        cfg = resolve(a)
    except config.ConfigError as e:
        print(e, file=sys.stderr)
        return 3
    return replay(a, cfg)


if __name__ == "__main__":
    sys.exit(main())
