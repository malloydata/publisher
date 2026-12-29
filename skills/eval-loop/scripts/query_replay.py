#!/usr/bin/env python3
"""Re-run a run's accepted queries against the served package, and time them. Stdlib only.

  python3 query_replay.py --set <set-dir> --from <run> [--label <name>]
                          [--baseline <replay>] [--target-version 1.2.0]
                          [--repeats <n>] [--slice <name> | --tag <t> | --only <qid>]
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
slower, or within the band (`latency_band` and `min_delta_ms` in eval.toml,
boxes/decide_rules.py: a change inside either is noise). A query answered
live on both sides whose SQL did not change (each row's `sql_sha`, from the
compile route) is neither: it is the noise. A query whose
source's data moved between the two replays is set aside: not compared and
not timed. `flip_table.py` prints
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

STOPPED PART WAY (a host that ends a command after ten minutes, a kill), nothing
above is written: run.json comes last, and a folder without it is no run. Each
finished query's row is in timings.jsonl, and the same command with the same
--label goes on from there. It goes on only when the server, the model, its
tables, the queries and the settings are the ones those rows were timed with and
the last thing written there is under two hours old (unusable). Otherwise the rows are put aside
and every query is timed again. run.json's `continued` says when it was taken up
again. The queries not asked yet come first. One that failed is asked once more
after them. One its command was ended on is asked again until it has run for
GIVE_UP_S as the first query of a command. Then its row says `not_measured`: it
did not fail, and a comparison counts it as missing (Timings.go_on).

STORED TABLES BUILT AGAIN while the queries are timed start the replay over,
once. When they are built again after that, the timings are kept and run.json's
`rebuilt` names the tables (Timings.tables_changed): a build schedule shorter
than the replay would keep it from ever ending. Only what is bound and serving
counts, so a build that failed changes nothing.

`--until-recorded` (R measure) keeps timings.jsonl when the run ends, and takes a
run that ended by the same rule: usable, it is written again and nothing is timed;
otherwise every query is timed again.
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
import threading
import time
import urllib.parse
import sys
import weakref
from typing import Any, Callable, Collection

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import domains  # noqa: E402
import ledger  # noqa: E402
import rules  # noqa: E402
import slices  # noqa: E402
import publisher_client  # noqa: E402
from flip_table import verdicts  # noqa: E402
import publisher_rest  # noqa: E402
from publisher_rest import (materialization_state, package_version,  # noqa: E402
                            package_versions)

# The timing of one query and what it reads off each response live in the
# Measure box, and the per-query answer check in the Score box
# (boxes/measure_replay.py, boxes/score_replay.py); the keep rule's speed test
# in the Decide box. This script uses them from there, so the two paths cannot drift.
from boxes.measure_replay import timed_query, compiled_sql, token_sign_in  # noqa: E402
from boxes.measure_replay import (COLD_FORMS, COLD_NONCE, EXTRACT_REASONS,  # noqa: E402,F401
                                  ROWS_KEPT, ROWS_SHA_DIGITS, SOURCE_RUN, canon,
                                  cold_query, cold_source, extract_refusal, retry_once, result_cache, rows_sha,
                                  served_by, shape, skipped, table_time, unauthorized, utc_now)
from boxes import chain, measure_replay  # noqa: E402
from boxes.score_replay import (ANSWER_HELD, COMPARED, FLOAT_REL_TOL, NOT_SET_ASIDE, answer,  # noqa: E402,F401
                                canon_coarse, complete_rows, data_moved, rows_close, same_sha, timed)
from boxes import decide_rules  # noqa: E402
from boxes.decide_rules import MIN_DELTA_MS, speed  # noqa: E402
from boxes import compare_rules  # noqa: E402
from boxes.pin_replay import workload_sha  # noqa: E402
# Ready and not stale, and the run's pins, are Pin's; the typical time, the
# repeats and whether the replay finished are Measure's.
from boxes import measure_rules, pin_rules  # noqa: E402

PHASE = "query-replay"


def served_package_dir(base: str, environment: str, package: str, sign_in: str = "") -> pathlib.Path | None:
    """The folder the server serves the package from, or None when it does not say. A published version has a folder
    of its own, named by its id with every `+` made `_`; a watched package is served from where it lies."""
    p = measure_replay.SignedIn(base, environment, package, sign_in)
    try:
        url = f"{p.base}/api/v0/environments"
        env = next((x for x in json.loads(p.send(url)) if x.get("name") == environment), {})
        version = p.get().get("versionId")
    except (publisher_client.CannotAsk, ValueError):
        return None
    lies = next((x.get("location") for x in env.get("packages") or [] if x.get("name") == package), None)
    at = pathlib.Path(env.get("location") or "/nowhere") / package / version.replace("+", "_") if version else lies
    return pathlib.Path(at) if at and pathlib.Path(at).is_dir() else None


def served_model_bytes(base: str, environment: str, package: str, model_path: str, sign_in: str = "") -> bytes | None:
    """One model file as the server answers from it, never as the working tree has it."""
    try:
        text = measure_replay.SignedIn(base, environment, package, sign_in).get(f"/models/{urllib.parse.quote(model_path, safe='')}").get("sourceText")
    except publisher_client.CannotAsk:
        return None
    return text.encode() if text else None


def base_version(folder: pathlib.Path | None) -> str | None:
    """`version` from a package folder's publisher.json."""
    try:
        return json.loads((folder / "publisher.json").read_text()).get("version") or None if folder else None
    except (OSError, ValueError):
        return None


def next_run_label(out: pathlib.Path, set_name: str, phase: str) -> str:
    """`<set>-<phase>-<nn>`, with nn the first number no folder beside `out`, or the run.json in it, already has."""
    stem, used = f"{set_name}-{phase}-", set()
    for folder in (x for x in out.parent.iterdir() if x.is_dir() and x != out) if out.parent.exists() else ():
        try:
            label = str(json.loads((folder / "run.json").read_text()).get("label") or "")
        except (OSError, ValueError):
            label = ""
        used |= {name.removeprefix(stem) for name in (folder.name, label) if name.startswith(stem)}
    return stem + next(n for n in (f"{i:02d}" for i in range(1, 10_000)) if n not in used)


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


def both_logged(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    """What the log says of one query on two lines (workload_from_logs.py's `logged`): two surfaces' runs together."""
    out = {**a, "runs": a["runs"] + b["runs"]}
    for k in ("bytes", "bytes_runs", "cached_runs"):
        if k in a or k in b:
            out[k] = a.get(k, 0) + b.get(k, 0)
    if "at" in a and "at" in b:
        out["at"] = sorted(a["at"] + b["at"])
    else:
        out.pop("at", None)
    return out


def workload(path: pathlib.Path, default_model: str | None) -> list[dict[str, Any]]:
    """The queries of a workload file: what people actually ran, from a host's logs.

    One JSON object per line: `query` (Malloy), and optionally `modelPath`,
    `givens`, `count` (how often it ran, default 1; a positive number, since a
    workload built from logs gives runs a day, which can be a fraction), `qid` and `report`
    (the path of the report the query is a tile of, when the log says; a
    query run with a report's path as its model is read as a tile without
    it, simulate.py's domains check). `logged` (workload_from_logs.py) says the
    runs were counted in a log; the replay's rows keep it. A rewritten query may say what its caller
    runs when it returns no rows (`when_empty`): both are then timed. The same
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
        # A count is runs a day when workload_from_logs.py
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
        when_empty = r.get("when_empty")
        if when_empty is not None and (not isinstance(when_empty, str) or not when_empty.strip()):
            raise SystemExit(f"Invalid when_empty on {path}:{n}: expected the query the caller runs when this one returns "
                             f"no rows, got {when_empty!r}. Fix: leave it out when the caller runs none")
        if qid in merged:
            if merged[qid].get("when_empty") != when_empty:
                raise SystemExit(f"Invalid when_empty on {path}:{n}: expected the same one on every line of query {qid}, got "
                                 f"{when_empty!r} after {merged[qid].get('when_empty')!r}. Fix: give each its own qid")
            merged[qid]["count"] += count
            if r.get("logged") and merged[qid].get("logged"):
                merged[qid]["logged"] = both_logged(merged[qid]["logged"], r["logged"])
            else:       # one line somebody typed: the runs are no longer the log's
                merged[qid].pop("logged", None)
        else:
            merged[qid] = {"qid": qid, "tags": r.get("tags") or [], "query": r["query"],
                           "givens": r.get("givens"), "modelPath": model, "count": count,
                           "source": source_of(r["query"])}
            if report:
                merged[qid]["report"] = report.strip()
            if when_empty:
                merged[qid]["when_empty"] = when_empty
            if isinstance(r.get("logged"), dict):
                merged[qid]["logged"] = r["logged"]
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
                   exports: Callable[[str], set[str] | None] = lambda m: None,
                   reports: Collection[str] = ()
                   ) -> tuple[list[dict[str, Any]], dict[str, list[str]]]:
    """The queries that can be replayed, and those left out, by why.

    A `modelPath` ending `.malloynb` is replaced by the model the notebook
    imports: the compile route refuses a notebook path, and the query reads
    that model's sources. A notebook that imports no model, or several, is
    left out. A query whose model the server no longer serves (`served`, the
    package's model paths, and `reports`, its reports', which answer queries at
    their own path) is left out too: the model was renamed or deleted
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
        if served is not None and model and model not in served and model not in reports:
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
                 # What the log it first came from said of it: without it this replay reads as no log's.
                 **({"logged": r["logged"]} if r.get("logged") else {}),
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


# Whether the server serves the package's current model is Pin's rule
# (pin_rules.model_state); the old name stays importable.
model_status = pin_rules.model_state
# The one flag that may time a stale package.
STALE_OVERRIDE = "Pass --allow-stale to time it on purpose."


def stale_refusal(publisher: str, environment: str, package: str, st: dict[str, Any]) -> str:
    """The refusal for a replay of a stale package (pin_rules.stale_refusal)."""
    return pin_rules.stale_refusal(publisher, environment, package, st, STALE_OVERRIDE)



def time_one(q: dict[str, Any], a: argparse.Namespace, version: str | None) -> dict[str, Any]:
    """One query: a warm-up, then `a.repeats` timed calls (boxes/measure_replay.time_one),
    each sent through this module's `timed_query`, and its SQL asked through its `compiled_sql`."""
    return measure_replay.time_one(q, a, version, lambda *x, **k: timed_query(*x, **k, sign_in=token_sign_in()),
                                   lambda *x, **k: compiled_sql(*x, **k, sign_in=token_sign_in()))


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
    all is marked `as_of_not_applied`, and the summary counts those. A query's
    `when_empty` text is cut off by its own source's field (`when_empty_cut`)."""
    if not ts:
        return
    lit = as_of_literal(ts)
    by_source = {}
    for f in fields:
        src, _, field = f.partition("=")
        if not (src.strip() and field.strip()):
            raise SystemExit(f"Invalid --time-field {f!r}: expected SOURCE=FIELD. Fix: --time-field events=event_ts")
        by_source[src.strip()] = quote_path(field.strip())
    old = {i: {"query": q["when_empty"]} for i, q in enumerate(queries) if q.get("when_empty")}
    for q in [*queries, *old.values()]:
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
    for i, o in old.items():
        queries[i]["when_empty_cut"] = {k: v for k, v in o.items() if k != "query"}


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




# The goal's slow run (eval.toml [performance] slow_query_ms's built-in).
SLOW_QUERY_MS = float(config.BUILTIN[("performance", "slow_query_ms")])


def summarize(rows: list[dict[str, Any]], budget_ms: int | None) -> dict[str, Any]:
    every = [r for r in rows if not r.get("error")]
    # A query that returned no rows has no time (measure_replay.empty_result): it is in none of the figures.
    ok = [r for r in every if r.get("median_ms") is not None]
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
        "errors": len(rows) - len(every),
        # Asked, and its command was ended first, each time (Timings.go_on): it did not fail, and has no time.
        "not_measured": sorted(r["qid"] for r in every if r.get("not_measured")),
        # Ran and returned no rows, so left out of every time here; and one row of zeros and nulls, timed.
        "empty": sorted(r["qid"] for r in every if r.get("empty")),
        "maybe_empty": sorted(r["qid"] for r in every if r.get("maybe_empty")),
        # The typical and slow times, each query counted as often as it runs
        # (measure_rules.typical_ms): the history app's figure, so the
        # console and the app print one number for one replay.
        "p50_ms": measure_rules.typical_ms(ok, 0.5),
        "p95_ms": measure_rules.typical_ms(ok, 0.95),
        # The goal's third number: the share of runs over slow_query_ms (1 s).
        "slow_query_ms": SLOW_QUERY_MS, "share_over_slow": measure_rules.share_over(ok, SLOW_QUERY_MS),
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


def fmt_no_givens(rows: list[dict[str, Any]]) -> list[str]:
    """The line for queries refused for access that sent no givens: logs keep no given values."""
    qids = [r["qid"] for r in rows if not r.get("givens") and re.match(
        r"HTTP 403\b|.*\bhas no value and no default\b", str(r.get("error") or ""), re.S)]
    if not qids:
        return []
    return [f"  {len(qids)} queries were refused for access and sent no givens: {', '.join(qids[:8])}"
            f"{', ...' if len(qids) > 8 else ''}. Logs keep no given values. Fix: make the workload again with "
            f"workload_from_logs.py --given NAME=VALUE, naming the given their source needs"]


def settle_empty(rows: list[dict[str, Any]], counted: dict[str, int | None]) -> None:
    """One row of zeros and nulls is no data once the count of its source, sent with the same givens, is 0
    (source_rows): the query is then left out of the timings like one that returned no rows."""
    for r in rows:
        if r.get("maybe_empty") and counted.get(r.get("source")) == 0:
            del r["maybe_empty"]
            r.update(measure_replay.empty_result(r, True))
            r["slow"] = False


def fmt_empty(rows: list[dict[str, Any]], source_rows: dict[str, int | None]) -> list[str]:
    """The lines for queries that found no data here, each with its likely cause."""
    out = []
    for r in rows:
        if not (r.get("empty") or r.get("maybe_empty")):
            continue
        sent = ", ".join(f"{k}={json.dumps(v)}" for k, v in (r.get("givens") or {}).items())
        why = ((f"{r.get('source')} holds no rows here" + (f" with {sent}" if sent else ""))
               if source_rows.get(r.get("source")) == 0 else
               f"the given {sent} may name a value with no data here" if sent else
               "a value it filters on may have no data here")
        out.append(f"    {r['qid']}: {'no rows' if not r.get('n_rows') else 'one row of zeros and nulls'}; {why}")
    if not out:
        return []
    n = sum(1 for r in rows if r.get("empty"))
    return [f"  {n} queries found no data here and are left out of every time above; {len(out) - n} returned one row of "
            f"zeros and nulls, which an aggregate over no data does and so may a true answer, and are timed:",
            *out[:20], *([f"    and {len(out) - 20} more"] if len(out) > 20 else []),
            "    Fix: give the workload values this server has data for (workload_from_logs.py --given NAME=VALUE)"]


def fmt_fell_back(queries: list[dict[str, Any]], rows: list[dict[str, Any]]) -> list[str]:
    """Whether a query whose caller runs another one on no rows did so here: only a key the table lacks shows it."""
    asked = [q["qid"] for q in queries if q.get("when_empty")]
    ran = [r["qid"] for r in rows if r.get("fell_back")]
    if not asked:
        return []
    return [f"  {len(ran)} of {len(asked)} queries with a when_empty returned no rows, so their old text ran too: "
            f"{', '.join(ran[:8])}" if ran else
            f"  NOT TESTED: a key the stored table lacks. None of the {len(asked)} queries with a when_empty returned no "
            f"rows. Fix: add a line whose given names a key newer than the build, and replay the base and this again"]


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
    # A gated source refuses a count that carries no givens, and holds other rows for other ones: it is counted
    # with its queries' givens when they all carry the same, and otherwise as before, with none.
    givens: dict[str, list[Any]] = {}
    for r in rows:
        src = r.get("source")
        if src and r.get("modelPath") and not r.get("error") and not r.get("not_measured"):
            model_of.setdefault(src, r["modelPath"])
            if r.get("givens") not in givens.setdefault(src, []):
                givens[src].append(r.get("givens"))
    out: dict[str, int | None] = {}
    for src, model in sorted(model_of.items()):
        start = utc_now()
        cut = ts if ts and src in fields else None
        got = timed_query(a.publisher, a.environment, a.package, model,
                                         count_query(src, fields.get(src), cut), timeout=a.timeout,
                                         givens=givens[src][0] if len(givens[src]) == 1 else None, version=version,
                          sign_in=token_sign_in())
        if calls is not None:
            # Each count is a warehouse job too: when it ran, so a reconcile
            # can tell it from the replay's own queries.
            calls[src] = {"start": start, "end": utc_now(), "modelPath": model,
                          "error": bool(got.get("error")), "as_of": cut}
        first = (got.get("rows") or [None])[0]
        n = first.get("rows__") if isinstance(first, dict) and not got.get("error") else None
        out[src] = int(n) if isinstance(n, (int, float)) else None
    return out


# A target closer to the floor than this share of it leaves a table almost nothing to win.
NEAR_FLOOR = 0.5


def floor(a: argparse.Namespace, rows: list[dict[str, Any]], version: str | None) -> dict[str, Any] | None:
    """The fastest this connection answers at all: a query that reads no rows (`where: false`), on the source, model
    and givens of the fastest query answered live, or the fastest repeat of any query, whichever was quicker. No
    table makes a query answered on this connection faster. None with nothing timed."""
    timed = [r for r in rows if r.get("min_ms") is not None and not r.get("error")]
    if not timed:
        return None
    quick = min(timed, key=lambda r: r["min_ms"])
    out = {"ms": quick["min_ms"], "by": f"the fastest repeat ({quick['qid']})"}
    live = [r for r in timed if r.get("source") and r.get("modelPath") and (r.get("served_by") or {}).get("kind") == "live"]
    if live:
        r = min(live, key=lambda r: r["min_ms"])
        for _ in range(2):      # the first call may compile
            got = timed_query(a.publisher, a.environment, a.package, r["modelPath"],
                                             f"run: {r['source']} -> {{ where: false; aggregate: n__ is count() }}",
                                             timeout=a.timeout, givens=r.get("givens"), version=version, sign_in=token_sign_in())
            ms = got.get("executionTimeMs") if got.get("executionTimeMs") is not None else got.get("roundTripMs")
            if not got.get("error") and isinstance(ms, (int, float)) and ms < out["ms"]:
                out = {"ms": round(ms, 1), "by": f"a query on {r['source']} that reads no rows"}
    return out


def goal_ms(cfg: config.Config) -> float:
    """The time a query is meant to come under: [performance] tail_ms, or slow_query_ms under `latency`."""
    def get(k: str) -> Any:
        return cfg.get("performance", k)
    return float(get("slow_query_ms") or SLOW_QUERY_MS) if get("objective") == "latency" else domains.settings(get)["tail_ms"]


def fmt_floor(low: dict[str, Any] | None, goal: float) -> list[str]:
    """The floor beside the target, and a warning when no table can leave much room between them."""
    if not low:
        return []
    out = [f"floor {low['ms']:g} ms ({low['by']})   target {goal:g} ms"]
    if low["ms"] > NEAR_FLOOR * goal:
        out.append(f"! the floor is {low['ms'] / goal:.0%} of the target: this connection takes that long to answer "
                   f"anything, so a table can only win the time above it. Fix: raise the target ([performance] "
                   f"tail_ms or slow_query_ms), or make the connection faster (network, a warehouse that is awake)")
    return out


def too_noisy(rows: list[dict[str, Any]], repeats: int, band: float) -> dict[str, Any] | None:
    """The queries whose repeats differ too widely to rank by (decide_rules.NOISY_SPREAD, and past the floor
    under which timings differ by noise alone), and the repeats to use. None when there are none."""
    got = []
    for r in rows:
        wide = decide_rules.spread([r.get("min_ms"), r.get("max_ms")]) if r.get("median_ms") is not None else None
        if wide and wide > max(decide_rules.NOISY_SPREAD * r["median_ms"], decide_rules.MIN_DELTA_MS):
            got.append((wide / r["median_ms"], r, decide_rules.repeats_for(wide, r["median_ms"], repeats, band)))
    if not got:
        return None
    worst = max(got, key=lambda x: x[0])[1]
    return {"qids": sorted(r["qid"] for _, r, _ in got), "repeats": max(n for _, _, n in got),
            "worst": {k: worst[k] for k in ("qid", "min_ms", "median_ms", "max_ms")}}


def fmt_noise(n: dict[str, Any] | None, repeats: int) -> list[str]:
    if not n:
        return []
    w = n["worst"]
    return [f"! the timings of {len(n['qids'])} quer{'y' if len(n['qids']) == 1 else 'ies'} are too noisy to rank "
            f"options by ({', '.join(n['qids'][:8])}): {w['qid']} took {w['min_ms']:g} to {w['max_ms']:g} ms over "
            f"{repeats} repeats, {w['median_ms']:g} typical. Fix: replay with --repeats {n['repeats']}"]


def count_query(src: str, field: str | None = None, ts: str | None = None) -> str:
    """The query source_rows counts a source with: with a time field and an
    --as-of time, only the rows at or before it, as apply_as_of cuts a query."""
    if field and ts:
        return f"run: {src} -> {{ where: {field} <= {as_of_literal(ts)}\n  aggregate: rows__ is count() }}"
    return f"run: {src} -> {{ aggregate: rows__ is count() }}"


def load_rows(run: pathlib.Path, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A stored replay's rows put back on its result rows. results.jsonl holds
    the hash and rows/<qid>.json the rows: without them a comparison could only
    read the hash, and the float tolerance check never ran against a baseline."""
    for r in rows:
        f = run / "rows" / f"{r.get('qid')}.json"
        if "rows" not in r and f.is_file():
            try:
                r["rows"] = json.loads(f.read_text())
            except ValueError:
                pass
    return rows


def fmt_compare(c: dict[str, Any], before: str, after: str, tally: bool = True) -> list[str]:
    """The comparison with the baseline in lines. `tally` False (--no-tally)
    leaves out which queries got faster or slower and the count: a latency
    confirm prints the keep rule's, with each query's noise, instead."""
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
        lines.append(f"  BLOCKED: {len(c['missing'])} queries {before} ran were not run here, or not measured, so their "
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
    held_aside = [q for q in c.get("set_aside") or [] if q not in (c.get("data_moved") or [])]
    if held_aside:
        lines.append(f"  set aside, not compared or timed: their source's data moved between the two "
                     f"replays: {', '.join(held_aside[:12])}")
    if c.get("rewritten"):
        other = {q for k in ("rows_changed", "broke", "missing", "rows_unverifiable", "rows_capped_untouched",
                             "unstable", "set_aside", "data_moved") for q in c.get(k) or []}
        held = [q for q in c["rewritten"] if q not in other]
        lines.append(f"  rewritten queries: the new text returned the old text's rows for {len(held)} of "
                     f"{len(c['rewritten'])}" + (f": {', '.join(held)}" if held else "")
                     + (f". Not for {', '.join(q for q in c['rewritten'] if q in other)} (its line here says why)"
                        if len(held) < len(c["rewritten"]) else ""))
    if c["query_changed"]:
        lines.append(f"  not compared, query text changed: {', '.join(c['query_changed'])}")
    if c.get("not_timed"):
        lines.append(f"  speed not compared, no call timed the query (a table timed on live under "
                     f"simulation, or the result cache answered every call): {', '.join(c['not_timed'])}")
    if not tally:
        return lines
    for label, xs in (("faster", c["faster"]), ("slower", c["slower"])):
        for e in xs:
            lines.append(f"  {label:7s} {e['qid'][:44]:44s} {e['before_ms']:>9.1f} -> "
                         f"{e['after_ms']:>9.1f} ms  x{e['ratio']}")
    control = decide_rules.control_words({u["qid"]: u["after_ms"] - u["before_ms"] for u in c.get("untouched") or []})
    if control:
        lines.append(f"  {control}")
    timed = len(c["faster"]) + len(c["slower"]) + c["within_band"]
    if not timed:
        lines.append("  no query kept its rows and ran in both, so speed was not compared")
        return lines
    if c.get("sameVersion") and c.get("swing") is not None:
        # The keep rule counts each query's move between replays of the
        # unchanged model in its noise (decide_rules.query_noise), so no
        # setting has to cover the largest. The band is a share of the old
        # time, at most 1 (eval.toml refuses more).
        lines.append(f"  the same package version both times, so this is noise: the largest "
                     f"move is {c['swing']:.0%} ({c['swing_qid']}). A latency confirm counts each "
                     f"query's moves between replays of the unchanged model in its noise; no setting "
                     f"needs to cover it")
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
    a.repeats = a.repeats or measure_rules.repeats(cfg)
    a.band = a.latency_band or cfg.get("performance", "latency_band")
    a.min_delta_ms = a.min_delta_ms if a.min_delta_ms is not None else cfg.get("performance", "min_delta_ms")
    a.budget_ms = a.budget_ms or cfg.get("performance", "budget_ms")
    runs = cfg.workdir() / "runs"
    if bool(a.from_run) == bool(a.queries):
        raise SystemExit("Invalid arguments: expected exactly one of --from <run> and "
                         "--queries <file>. Fix: --from for an eval run's or a replay's "
                         "queries, --queries for a file of logged ones")
    if a.from_run:
        a.from_run = run_path(runs, a.from_run, "--from")
    elif not a.queries.is_file():
        raise SystemExit(f"no workload file at {a.queries}. Fix: write it from the logs (workload_from_logs.py), "
                         f"or by hand, one query a line: {{\"qid\": ..., \"count\": 1, \"query\": \"run: ...\", "
                         f"\"modelPath\": ...}}")
    if a.baseline:
        a.baseline = run_path(runs, a.baseline, "--baseline")
    if a.out is None:
        a.label = a.label or next_run_label(runs / "_", cfg.set_name, "perf")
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


def served_identity(a: argparse.Namespace) -> dict[str, str]:
    """publisher_rest.package_identity of the package, {} when it cannot be read."""
    try:
        return publisher_rest.package_identity(a.publisher, a.environment, a.package)
    except Exception:  # noqa: BLE001 -- a pin it cannot read is left out, not fatal
        return {}


def served_sha(a: argparse.Namespace) -> str | None:
    """The server's `sourceContentSha` for the package, or None."""
    return served_identity(a).get("sourceContentSha")


def pin_version(a: argparse.Namespace) -> dict[str, Any] | None:
    """The version every request names. REST pins it, so nothing has to be `latest`."""
    pv = package_version(a.publisher, a.environment, a.package)
    if not a.target_version:
        if not pv.get("id"):
            # An unversioned package: record the version its publisher.json
            # names, as an answer run does, so `versions` can tell edits apart.
            base = base_version(served_package_dir(a.publisher, a.environment, a.package, token_sign_in()))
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


def served_models(a: argparse.Namespace) -> tuple[set[str] | None, set[str]]:
    """The paths the package answers queries at: its models', and its reports'
    (`/models` leaves out a report with layout="linear"). Models None when
    either list cannot be read: then no query is left out for its model."""
    where = (a.publisher, a.environment, a.package, getattr(a, "target_version", None))
    try:
        return set(publisher_rest.model_paths(*where)), set(publisher_rest.report_paths(*where) or [])
    except Exception:  # noqa: BLE001 -- unknown is not "gone"
        return None, set()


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


def unlike_baseline(a: argparse.Namespace) -> str | None:
    """Why this replay cannot be compared with `--baseline`, or None, asked
    before the replay is paid for. A baseline that did not finish (aborted,
    incomplete) cannot.

    A cold replay times the warehouse and a warm one may time its cache; two
    replays cut off at different `--as-of` times read different rows; a
    typical time over another number of timed calls is another statistic.
    Each difference reads as a speed change, or a changed answer, that no edit
    made. Which settings refuse is Compare's rule (compare_rules.SETTING_RULES,
    the one home): the shared comparison refuses the same pair for every other
    caller. A setting the baseline never recorded is not counted as different."""
    from boxes import compare_rules
    try:
        was = json.loads((a.baseline / "run.json").read_text())
    except (OSError, ValueError):
        return None
    if was.get("status") not in (None, "complete"):
        return (f"Invalid --baseline {a.baseline.name}: its status is {was.get('status')!r}, not "
                f"complete, so some of its queries were never timed or checked. Fix: name a "
                f"complete replay, or replay the baseline again")
    # Each setting under the name Measure records it by (measure_replay.measure_run), and its flag here.
    flags = {"cold": ("cold", "--cold"), "as_of": ("asOf", "--as-of"), "repeats": ("repeats", "--repeats")}
    now = {"cold": getattr(a, "cold", False) is True, "as_of": getattr(a, "as_of", None),
           "repeats": getattr(a, "repeats", None)}
    then = {name: was[key] for name, (key, _) in flags.items() if key in was}
    moved = [f"{flags[name][1]} {before!r} there and {here!r} here"
             for name, before, here, _ in compare_rules.setting_differences("replay", then, now)]
    if not moved:
        return None
    return (f"Invalid --baseline {a.baseline.name}: it was replayed with other settings "
            f"({'; '.join(moved)}), so a difference would be the setting, not the edit. "
            f"Fix: replay with the baseline's settings, or replay the baseline again with these")


# The timings of a replay, in its folder until the run ends (or, --until-recorded, until it is recorded).
TIMINGS = "timings.jsonl"
# Timings are used only this soon after the last line written beside them: later, the data and the load on the warehouse may
# have moved, and the first timings are no longer beside the last.
USE_WITHIN_S = 2 * 3600
# A query is given up as not measured once commands that asked it first were ended with it running for this long in all:
# most of the ten minutes a host gives a command. A shorter run, a command stopped by hand, says little of the query.
GIVE_UP_S = 8 * 60
# How often a replay marks timings.jsonl while it runs, so the next command can tell when this one was ended.
ALIVE_EVERY_S = 5


def served_content(a: argparse.Namespace, version: dict[str, Any] | None, sha: str | None) -> str | None:
    """What tells the model the server answers with from any other: the pinned version's content hash, else the
    package's (`sha`), else a hash of its models' texts, each with the word that says which. None when the server says
    none of them. Only two of one kind compare (another_model)."""
    if (version or {}).get("contentHash"):
        return f"version {version['contentHash']}"
    if sha:
        return f"package {sha}"
    try:
        texts = publisher_rest.package_models(a.publisher, a.environment, a.package,
                                              version=getattr(a, "target_version", None))
    except Exception:  # noqa: BLE001 -- not known, and said so
        return None
    return ("texts " + hashlib.sha256(json.dumps(texts, sort_keys=True).encode()).hexdigest()
            if texts and all(texts.values()) else None)


def another_model(was: str | None, now: str | None) -> bool | None:
    """Whether two served_content name two models; None when they cannot be compared."""
    return was != now if was and now and was.split()[0] == now.split()[0] else None


def timed_with(a: argparse.Namespace, queries: list[dict[str, Any]], version: dict[str, Any] | None,
               mat: dict[str, Any], boot: str | None) -> dict[str, Any]:
    """Everything a timing depends on that a later command could change, by the words a refusal says it in. Two
    commands whose answers are equal time the same thing."""
    # What is bound and serving, never the newest build: a build that failed changed no table.
    tables = {k: mat[k] for k in ("persistSources", "refusedSources", "extractSources", "manifestBindingStatus",
                                  "manifestEntryCount", "storageServeBindings", "mode", "notServing",
                                  "boundTables", "boundManifestDigest") if k in mat}
    if "extracts" in mat:
        tables["extracts"] = [[x.get(k) for k in ("source", "state", "generation")] for x in mat["extracts"]]
    # Not the server's `servedRevision`: before 0.31.0 it is new for each load, and each replica of a host may say its own.
    out = {"model": served_content(a, version, served_sha(a)), "server start": boot, "tables": tables,
           "server": ledger.public_url(a.publisher), "package version": [a.environment, a.package, (version or {}).get("id")],
           "queries": hashlib.sha256(json.dumps(queries, sort_keys=True, default=str).encode()).hexdigest(),
           "settings": {"repeats": a.repeats, "cold": getattr(a, "cold", False) is True, "timeout": a.timeout,
                        "as_of": getattr(a, "as_of", None), "time_field": getattr(a, "time_field", None) or []},
           "replay script": hashlib.sha256(b"".join(pathlib.Path(f).read_bytes() for f in (
               __file__, measure_replay.__file__))).hexdigest()}
    return json.loads(json.dumps(out, default=str))


def hours_since(then: str) -> float:
    at = lambda t: datetime.datetime.fromisoformat(t.replace("Z", "+00:00"))  # noqa: E731
    return (at(ledger.now()) - at(then)).total_seconds() / 3600


def unusable(was: dict[str, Any], now: dict[str, Any], last: str | None = None) -> tuple[str | None, list[str]]:
    """Whether timings taken with `was` (timed_with) may be used for a measurement of `now`: the one rule for a
    replay stopped part way, one that ended and was not recorded, a baseline replayed beside a confirm, and a
    replay's own first and last timing. (why not or None, what the server said then and does not say now). The
    second is no reason to drop them: the server may only be busy. `last` is when their replay last wrote a line,
    None for a moment ago."""
    differ = [k for k in was if k not in ("model", "tables") and None not in (was[k], now[k]) and was[k] != now[k]]
    moved = another_model(was["model"], now["model"])
    if moved:
        differ.insert(0, "model")
    both = was["tables"].keys() & now["tables"].keys()
    if any(was["tables"][k] != now["tables"][k] for k in both) or now["tables"].keys() - both:
        differ.append("tables")
    if differ:
        return f"the {' and the '.join(differ)} changed since they were timed", []
    if last is not None:
        if was["model"] is None:
            return "the server did not say which model it served, so another may answer now", []
        if (age := hours_since(last)) * 3600 > USE_WITHIN_S:
            return f"the last line there is {age:.1f} hours old, and the data or the warehouse's load may have moved", []
    silent = [k for k in was if k not in ("model", "tables") and was[k] is not None and now[k] is None]
    silent += ["model"] if moved is None and was["model"] is not None else []
    return None, silent + (["tables"] if was["tables"].keys() - both else [])


def only_tables_changed(was: dict[str, Any], now: dict[str, Any], last: str | None = None) -> bool:
    return unusable({**was, "tables": now["tables"]}, now, last)[0] is None


def rebuilt_words(was: dict[str, Any], now: dict[str, Any]) -> str:
    """What changed between two `tables` of timed_with, for the caveat a replay carries."""
    a, b = was.get("boundTables") or {}, now.get("boundTables") or {}
    said = [f"{k} was built again" + (f" at {b[k][1]}" if b[k][1] else "") if k in a and k in b else
            f"{k} has a table now" if k in b else f"{k} has no table now"
            for k in sorted({*a, *b}) if a.get(k) != b.get(k)]
    return "; ".join(said) or "the stored tables that serve changed"


def keep_alive(file: Any) -> None:
    """Mark the file every ALIVE_EVERY_S until it is closed. `file` is a weak reference: the lock on it must end with
    the replay."""
    while (f := file()) is not None and not f.closed:
        try:
            os.utime(f.fileno())
        except (OSError, ValueError):
            return
        del f
        time.sleep(ALIVE_EVERY_S)


def lines_beside(path: pathlib.Path) -> list[dict[str, Any]]:
    """The whole lines of another replay's timings.jsonl, none when it has none. A kill may have cut the last short."""
    raw = path.read_bytes().splitlines(keepends=True) if path.is_file() else []
    return [json.loads(x) for x in raw if x.endswith(b"\n")]


class Timings:
    """The timings of a replay, one line each as its query finishes, so a command that is killed loses only the
    query it was on. The first line is what they were timed with (timed_with), and a line before each query says it
    is asked. One command at a time writes them: a host may end a command and leave the replay it started running."""

    def __init__(self, out: pathlib.Path, beside: pathlib.Path | None = None, baseline: pathlib.Path | None = None):
        self.out, self.path, self.beside, self.baseline = out, out / TIMINGS, beside, baseline
        self.started, self.continued, self.after = ledger.now(), [], None
        self.rebuilt: list[str] = []   # what was built again while it ran, the first time and then the last
        self.asked = 0   # queries this command has asked
        out.mkdir(parents=True, exist_ok=True)
        self.open()

    def open(self) -> None:
        import fcntl
        self.file = self.path.open("a+b")
        try:
            fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.file.close()
            raise SystemExit(f"Refused: another command is replaying into {self.out} now, perhaps one a time limit "
                             f"left running. Fix: wait until it writes run.json, or stop it and run this again") from None
        self.last_alive = os.fstat(self.file.fileno()).st_mtime   # before this command writes to it
        threading.Thread(target=keep_alive, args=(weakref.ref(self.file),), daemon=True).start()

    def write(self, line: dict[str, Any]) -> None:
        self.file.write(json.dumps(line, default=str).encode() + b"\n")
        self.file.flush()
        os.fsync(self.file.fileno())

    def header(self, now: dict[str, Any]) -> None:
        self.write({"timed_with": now, "started": self.started, "rebuilt": self.rebuilt})

    def ask(self, qid: str) -> None:
        self.write({"asked": qid, "at": ledger.now(), "first": self.asked == 0})
        self.asked += 1

    def add(self, row: dict[str, Any]) -> None:
        self.write({"at": ledger.now(), "row": row})

    def read(self) -> list[dict[str, Any]]:
        """The whole lines. One a kill cut short is taken off the file, and a query its command was ended on gets a
        line that says how long it had run."""
        self.file.seek(0)
        lines, good = [], 0
        for raw in self.file.read().splitlines(keepends=True):
            try:
                if not raw.endswith(b"\n"):
                    break
                lines.append(json.loads(raw))
            except ValueError:
                break
            good += len(raw)
        self.file.truncate(good)
        last = next((x for x in reversed(lines) if x.keys() & {"asked", "row", "cut"}), {})
        if "asked" in last:
            ran = self.last_alive - datetime.datetime.fromisoformat(last["at"].replace("Z", "+00:00")).timestamp()
            lines.append({"cut": last["asked"], "ran_s": max(0, round(ran)), "first": last["first"]})
            self.write(lines[-1])
        return lines

    def put_aside(self) -> pathlib.Path:
        k = 1
        while (to := self.out / f"timings-{k}.jsonl").exists():
            k += 1
        self.path.rename(to)
        self.file.close()
        return to

    def tables_changed(self, was: dict[str, Any], now: dict[str, Any]) -> bool:
        """The stored tables changed and nothing else did: whether to time every query again. Yes the first time. A
        schedule may build again before a replay can end, so the next time the timings are kept, and `rebuilt` (in
        run.json) says what was built."""
        again = not self.rebuilt
        said = rebuilt_words(was["tables"], now["tables"])
        self.rebuilt = [*self.rebuilt[:1], said]
        if again:
            aside = self.put_aside()
            self.open()
            self.started, self.continued, self.after = ledger.now(), [], None
            print(f"! the tables changed since they were timed ({said}). The timings are in {aside}. Every query is "
                  f"timed again, once", flush=True)
        self.header(now)
        if again:
            self.refuse_old_baseline()
        return again

    def refuse_old_baseline(self) -> None:
        """Every query is to be timed from here, so the baseline replayed beside this must be of now too: until this
        one went on, its lines kept that one fresh (--beside). This folder now holds none, so the same command
        times the baseline again first. A baseline recorded before has no timings, and is not judged here."""
        last = max((x["at"] for x in lines_beside(self.baseline / TIMINGS) if "at" in x), default=None) \
            if self.baseline else None
        if last and hours_since(last) * 3600 > USE_WITHIN_S:
            self.file.close()
            raise SystemExit(f"stopped: every query is to be timed from the start, and the baseline beside it was "
                             f"timed {hours_since(last):.1f} hours ago, so the two would not be of the same time. "
                             f"Fix: run the same command again, which times the baseline again first")

    def refuse_silent(self, silent: list[str]) -> None:
        if silent:
            self.file.close()
            raise SystemExit(f"Refused: the server does not say its {' and its '.join(silent)} now, so nothing shows "
                             f"that the timings in {self.path} are of what it serves. They are kept. Fix: run the "
                             f"same command again once the server answers; or delete {self.out} and run it again, "
                             f"which times every query again")

    def go_on(self, now: dict[str, Any], queries: list[dict[str, Any]]
              ) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
        """(the rows to keep, by qid; the queries left to ask, in order). The ones no command asked come first, so
        a few that always fail cannot keep the rest from being timed. A query that failed is asked once more. One
        its command was ended on is asked again until it had GIVE_UP_S as the first of a command, and is then not
        measured. So the same command, run often enough, always ends. A run that ended asks nothing again."""
        lines = self.read()
        timed, headers = ([x for x in lines if k in x] for k in ("row", "timed_with"))
        self.rebuilt = headers[-1].get("rebuilt") or [] if headers else []
        if timed or any("asked" in x for x in lines):
            # From the last line written, a query asked as well: commands that finish none still go on. A finished
            # baseline is as fresh as the confirm still going on beside it (--beside).
            with_confirm = [*lines, *lines_beside(self.beside / TIMINGS)] if self.beside else lines
            was, last = headers[-1]["timed_with"], max(x["at"] for x in with_confirm if "at" in x)
            self.started = headers[0]["started"]
            why, silent = unusable(was, now, last)
            if not why:
                self.refuse_silent(silent)
            elif only_tables_changed(was, now, last):
                lines = [] if self.tables_changed(was, now) else lines
            else:
                print(f"! {len(timed)} timings an earlier command left here are not used: {why}. They are in "
                      f"{self.put_aside()}. Every query is timed again", flush=True)
                self.open()
                self.started, self.rebuilt, lines = ledger.now(), [], []
        ended = (self.out / "run.json").exists()
        # From here the folder is no run until this command ends.
        for name in ("run.json", "results.jsonl", "summary.json"):
            (self.out / name).unlink(missing_ok=True)
        if not any("row" in x or "asked" in x for x in lines):
            self.file.truncate(0)
            self.header(now)
            self.refuse_old_baseline()
            return {}, queries
        rows, asked, failed, ran = {}, set(), {}, {}
        for x in lines:
            if "asked" in x:
                asked.add(x["asked"])
                self.after = None
            elif "row" in x:
                rows[x["row"]["qid"]] = x["row"]
                failed[x["row"]["qid"]] = failed.get(x["row"]["qid"], 0) + bool(x["row"].get("error"))
            elif "cut" in x:
                ran.setdefault(x["cut"], []).append(x["ran_s"] if x["first"] else 0)
            elif "after" in x:
                self.after = x["after"]
        kept = {q: r for q, r in rows.items() if self.after or not r.get("error") or failed[q] > 1}
        for q in queries:
            if q["qid"] not in kept and sum(ran.get(q["qid"], [])) >= GIVE_UP_S:
                kept[q["qid"]] = not_measured(q, sum(ran[q["qid"]]))
                self.add(kept[q["qid"]])
        left = sorted((q for q in queries if q["qid"] not in kept), key=lambda q: (
            q["qid"] in asked, q["qid"] in rows, len(ran.get(q["qid"], []))))
        self.continued = [x["continued"] for x in lines if "continued" in x]
        if left or not ended:
            self.continued.append({"at": ledger.now(), "timed": len(kept)})
            self.write({"continued": self.continued[-1]})
        return kept, left

    def done(self, keep: bool) -> None:
        if not keep:
            self.path.unlink(missing_ok=True)
        self.file.close()


def not_measured(q: dict[str, Any], ran: int) -> dict[str, Any]:
    """The row of a query no command here had the time for. It did not fail, and nothing is known of its answer."""
    return {**{k: q.get(k) for k in ("qid", "tags", "query", "givens", "modelPath", "source")},
            "count": q.get("count") or 1, "call_log": [], "rows_sha": None, "n_rows": None, "median_ms": None,
            "error": None, "served_from": [], "not_measured":
            f"it ran for {ran} s as the first query of a command, and each time the command was ended before it "
            f"finished. Fix: run the replay where a command may run longer, or with a lower --repeats or --timeout"}


def holds_a_run(out: pathlib.Path, files: list[str]) -> str:
    return f"{out} already holds a run ({', '.join(files)}). Fix: pass a new --label or --out."


def too_slow(a: argparse.Namespace, row: dict[str, Any]) -> bool:
    return bool(a.budget_ms and row.get("median_ms") is not None and row["median_ms"] > a.budget_ms)


def replay(a: argparse.Namespace, cfg: config.Config) -> int:
    held = [f for f in ("run.json", "results.jsonl") if (a.out / f).exists()]
    if held and not (a.out / TIMINGS).exists() or "run.json" in held and not a.until_recorded:
        raise SystemExit(holds_a_run(a.out, held))
    if a.baseline and unlike_baseline(a):
        raise SystemExit(unlike_baseline(a))
    # Before anything is timed: a stale package answers from an older model,
    # so its times and rows would be put down to the files on disk.
    # A pinned version (--target-version) is judged by its own entry, not another version's.
    served_model = model_status(a.publisher, a.environment, a.package, getattr(a, "target_version", None))
    ok, said, _ = pin_rules.ready(None, model=served_model, where=(a.publisher, a.environment, a.package),
                                  stale_override=STALE_OVERRIDE,
                                  allow_stale=getattr(a, "allow_stale", False))
    if not ok:
        raise SystemExit(said)
    if served_model.get("stale"):
        served_model["allowed"] = True
        print(f"! {a.package} is served stale (--allow-stale): these times are the old model's. "
              f"The server says: {served_model.get('message')}", flush=True)
    if a.queries:
        default_model = a.model_path or cfg.set_meta.get("targetModelPath")
        queries = workload(a.queries, default_model)
        origin = a.queries
        served, reports = served_models(a)
        queries, dropped = resolve_models(queries, served, lambda p: notebook_text(a, cfg, p),
                                          lambda p: model_exports(a, p), reports)
        if dropped["remapped"]:
            print(f"! remapped {len(dropped['remapped'])} queries whose logged model {a.package} no longer "
                  f"serves to {fallback_model(served or set())}, which exports their source: "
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
    now = timed_with(a, queries, version, mat, served_model.get("bootId"))
    timings = Timings(a.out, getattr(a, "beside", None), a.baseline)
    if (a.out / "run.json").exists() and not a.until_recorded:
        timings.file.close()  # another command ended it since the check above
        raise SystemExit(holds_a_run(a.out, ["run.json"]))
    kept, left = timings.go_on(now, queries)
    print(f"[{a.label}] " + ("every query is timed already, and none is timed again" if not left else
                             f"going on: {len(kept)} of {len(queries)} queries are timed already" if timings.continued
                             else f"each timing is kept as it finishes. If this is stopped, run the same command "
                                  + ("again" if a.until_recorded else f"with --label {a.label}") + " to go on"),
          flush=True)
    for q in queries:
        q["tags"] = tags.get(q["qid"], q.get("tags") or [])
    while left:
        for i, q in enumerate(left, len(queries) - len(left) + 1):
            timings.ask(q["qid"])
            kept[q["qid"]] = row = time_one(q, a, vid)
            timings.add(row)
            print(f"[{a.label}] {i}/{len(queries)} {q['qid'][:40]:40s} "
                  + (f"ERROR {row['error'][:60]}" if row.get("error")
                     else f"{'no rows':>12s}  not timed" if row.get("empty")
                     else f"{row['median_ms']:>9.1f} ms" + ("  SLOW" if too_slow(a, row) else "")),
                  flush=True)
            # A model edited and put back is caught where it is seen: the end alone would look like the start. A
            # published version never changes.
            sha = None if vid else served_sha(a)
            seen = f"package {sha}" if sha else None
            if another_model(now["model"], seen):
                break
        # The first timing and the last must be of one thing: the same rule as for timings an earlier command left.
        boot = model_status(a.publisher, a.environment, a.package, getattr(a, "target_version", None)).get("bootId")
        mat_now = materialization_state(a.publisher, a.environment, a.package, vid)
        ended = timed_with(a, queries, version, mat_now, boot)
        ended["queries"] = now["queries"]  # as_of puts the form that ran into each query
        if another_model(now["model"], seen):
            ended["model"] = seen
        why, silent = unusable(now, ended)
        if not why:
            timings.refuse_silent(silent)
            break
        if not only_tables_changed(now, ended):
            aside = timings.put_aside()
            raise SystemExit("stopped: " + (pin_rules.other_server(a.publisher, served_model.get("bootId"), boot) or (
                f"{why.replace('since they were timed', 'while the replay ran')}, so some timings of {a.package} are "
                f"of another state than the rest. Nothing of this run is recorded as a result; the timings are in "
                f"{aside}. Fix: run it again, and change no model file until it ends")))
        again = timings.tables_changed(now, ended)
        now, mat = ended, mat_now
        if not again:
            break
        kept, left = {}, queries
    rows = [kept[q["qid"]] for q in queries]
    for q, row in zip(queries, rows):
        row["tags"], row["slow"] = q["tags"], too_slow(a, row)
    if len(timings.rebuilt) > 1:
        print(f"! the tables were built again while the replay ran, and once more after every query was timed again "
              f"({timings.rebuilt[-1]}). It is not timed a third time: some timings are of the tables before that "
              f"build, and run.json's `rebuilt` says so", flush=True)

    # What each source held when this replay read it: a later replay compares
    # answers only where both read the same data, and a source that holds
    # nothing under a query's givens says the query found nothing.
    if timings.after:
        count_calls, counted, least = (timings.after[k] for k in ("calls", "counted", "floor"))
    else:
        count_calls = {}
        counted = source_rows(a, rows, vid, count_calls)
        least = floor(a, rows, vid)
        timings.write({"after": {"calls": count_calls, "counted": counted, "floor": least}})
    settle_empty(rows, counted)
    summary = summarize(rows, a.budget_ms)
    summary["materialization_mode"] = materialization_mode(mat, rows)
    # Measure's one rule (measure_rules.run_status): a replay in which too many
    # queries errored measured the harness, not the model, and is incomplete.
    # Marked complete, it became the record the next replay compared with.
    status = measure_rules.run_status(stopped=False, moved=False, items=summary["queries"],
                                      void=summary["errors"] + len(summary["not_measured"]))
    summary["build"] = build_summary(mat.get("builds"))
    summary["source_rows_calls"], summary["source_rows"] = count_calls, counted
    summary["floor"] = least
    summary["too_noisy"] = too_noisy(rows, a.repeats, a.band)
    if a.baseline:
        base_rows = load_rows(a.baseline, ledger.read_jsonl(a.baseline / "results.jsonl"))
        try:
            base_summary = json.loads((a.baseline / "summary.json").read_text())
        except (OSError, ValueError):
            base_summary = {}
        # The comparison through Measure, Score and Compare (boxes/chain.rows_lists), kept as lists.
        summary["compare"] = {"baseline": a.baseline.name,
                              **chain.rows_lists(base_rows, rows, a.band, a.min_delta_ms,
                                                 base_summary.get("source_rows"), summary["source_rows"],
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
        "phase": PHASE, "started": timings.started, "status": status,
        "packageVersion": version, "fromRun": origin.name,
        # What the server says it served (a hash over every model file), so a
        # later run can tell the same model from another when no version
        # names it (an unversioned package has no contentHash).
        **pin_rules.served_pins(a.publisher, a.environment, a.package,
                                served_model_bytes(a.publisher, a.environment, a.package, default_model, token_sign_in())
                                if default_model else None),
        "packageSha": sha, "bootId": served_model.get("bootId"),
        "setName": cfg.set_meta.get("name") or cfg.set_name,
        "datasetVersion": cfg.set_meta.get("datasetVersion"),
        "datasetSha": ledger.dataset_sha(a.set_dir),
        "workloadSha": workload_sha(pathlib.Path(a.queries))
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
        "latencyBand": a.band, "minDeltaMs": a.min_delta_ms, "materialization": {**mat, "modelStatus": served_model},
        # The sources the edit touched (--touched), which a cut-off result is judged by: the Scorer
        # R records the replay with reads it back.
        "touched": sorted({s.strip() for s in a.touched.split(",") if s.strip()}) if a.touched is not None else None,
        # The replay it was compared with, and the queries compared across a rewrite of their caller.
        "baselineRun": a.baseline.name if a.baseline else None,
        "rewritten": sorted({s.strip() for s in (a.rewritten or "").split(",") if s.strip()}) if a.baseline else None,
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
    if getattr(a, "only_described", None):
        pins["onlyDescribed"] = a.only_described
    if timings.continued:
        pins["continued"] = timings.continued
    if len(timings.rebuilt) > 1:
        pins["rebuilt"] = timings.rebuilt[-1]
    # run.json last: until it is there the folder is no run, whatever else a kill left in it.
    (a.out / "rows").mkdir(exist_ok=True)
    for r in rows:
        (a.out / "rows" / f"{r['qid']}.json").write_text(json.dumps(r.pop("rows", []), indent=1,
                                                                    default=str))
    ledger.write_events(a.out / "results.jsonl", rows)
    (a.out / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    pin_rules.write_pins(a.out, pins)
    timings.done(a.until_recorded)

    s = summary
    base = (version or {}).get("baseVersion")
    shown = vid or (f"{base} (unpublished)" if base else "working copy")
    print(f"\nquery replay of {origin.name}: {s['queries']} queries, {s['errors']} errors, "
          f"version {shown}")
    print(f"p50 {s['p50_ms']} ms   p95 {s['p95_ms']} ms   max {s['max_ms']} ms   "
          f"total {s['total_ms']} ms"
          + (f"   runs over {s['slow_query_ms'] / 1000:g} s {s['share_over_slow']:.0%}"
             if s.get("share_over_slow") is not None else "")
          + (f"   over {a.budget_ms} ms: {len(s['slow'])}" if a.budget_ms else ""))
    if pins.get("onlyDescribed"):
        print(f"  the draft timed is not the published version: {', '.join(pins['onlyDescribed'])}")
    if pins.get("rebuilt"):
        print(f"  some timings are of tables since replaced: {pins['rebuilt']}")
    for l in fmt_floor(s["floor"], goal_ms(cfg)) + fmt_noise(s["too_noisy"], a.repeats):
        print(l)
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
    for r in rows:
        if r.get("not_measured"):
            print(f"  not measured: {r['qid']}: {r['not_measured']}")
    for l in fmt_no_givens(rows) + fmt_empty(rows, s["source_rows"]) + fmt_fell_back(queries, rows):
        print(l)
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
        print("\n".join(fmt_compare(s["compare"], a.baseline.name, a.label, tally=not getattr(a, "no_tally", False))))
    print("\n".join(fmt_build(s["build"], s.get("compare", {}).get("build_before")
                              if "compare" in s else None)))
    print(f"\nrun directory: {a.out}")
    if status != "complete":
        print(f"! {s['errors']} of {s['queries']} queries errored, more than "
              f"{measure_rules.VOID_SHARE_LIMIT:.0%} of them, so the replay timed the harness, not the "
              f"model. The run is marked {status}: it is not a record and is not shared. Fix the first "
              f"error above and replay again.")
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
                    help="timed calls per query after one warm-up; default [performance] repeats in eval.toml "
                         "(boxes/measure_rules.py repeats)")
    ap.add_argument("--budget-ms", type=int, default=None,
                    help="mark a query slower than this; default [performance] budget_ms")
    ap.add_argument("--latency-band", type=float, default=None,
                    help="a change under this fraction is noise; default [performance] "
                         "latency_band")
    ap.add_argument("--min-delta-ms", type=float, default=None,
                    help="a change under this many ms is noise whatever its ratio; default "
                         "[performance] min_delta_ms")
    ap.add_argument("--only", action="append", default=None, metavar="QID")
    slices.add_arguments(ap)
    ap.add_argument("--timeout", type=int, default=measure_rules.QUERY_TIMEOUT_S, help="seconds per query call")
    ap.add_argument("--as-of", default=None, metavar="TIMESTAMP",
                    help="replay as of this time (a candidate's build time): each query on a source "
                         "named by --time-field gets `where: <field> <= @TIMESTAMP` on that source, so "
                         "rows logged since do not read as a changed answer; the rest are counted")
    ap.add_argument("--time-field", action="append", default=[], metavar="SOURCE=FIELD",
                    help="with --as-of: a log-shaped source and its time field (repeatable)")
    ap.add_argument("--allow-stale", action="store_true",
                    help="time the package even when GET /api/v0/status says it is served stale "
                         "(its last reload failed, so it answers from an older model). Default: refuse")
    ap.add_argument("--until-recorded", action="store_true",
                    help="keep timings.jsonl when the run ends, and use a run that ended in this folder when it may "
                         "stand for this measurement (R measure, which deletes the file once it recorded the run)")
    ap.add_argument("--beside", type=pathlib.Path, metavar="DIR",
                    help="the folder of the confirm replay this baseline is for: while that one goes on, a finished "
                         "baseline does not get too old (R measure --confirm passes it)")
    ap.add_argument("--only-described", action="append", metavar="FILE",
                    help="what of the draft it times differs from the published version, or could not be compared, and "
                         "does not stop it: recorded in run.json (R measure compares them and passes it)")
    ap.add_argument("--no-tally", action="store_true",
                    help="leave out which queries got faster or slower and the count (R measure --confirm "
                         "prints the keep rule's tally instead)")
    ap.add_argument("--cold", action="store_true",
                    help="refine every call with a filter that is always true and new each time, "
                         "so the warehouse's result cache answers none of them")
    a = ap.parse_args(argv)
    if a.repeats is not None and a.repeats < 1:
        raise SystemExit(f"Invalid --repeats {a.repeats}: expected 1 or more. "
                         f"Fix: leave it out to use the set's [performance] repeats, or --repeats {measure_rules.repeats()}")
    try:
        cfg = resolve(a)
    except config.ConfigError as e:
        print(e, file=sys.stderr)
        return 3
    return replay(a, cfg)


if __name__ == "__main__":
    sys.exit(main())
