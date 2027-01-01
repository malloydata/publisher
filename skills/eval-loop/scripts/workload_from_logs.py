#!/usr/bin/env python3
"""Turn query logs into a workload file a query replay can time. Stdlib only.

  python3 workload_from_logs.py --package storefront --publisher http://localhost:4000 > workload.jsonl
  python3 workload_from_logs.py --package storefront --publisher-log server.log > workload.jsonl
  python3 workload_from_logs.py --package storefront --rows executions.jsonl > workload.jsonl

The queries people actually ran, each with how often it ran, in the format the
evaluation loop's speed run reads (`queries` under [speed] in loop.toml; one JSON
object per line: `query`, `count`, `modelPath`, `givens`, `loggedMs`, and
`surface` when the rows name one). `loggedMs` is the middle of the times the log
holds for the query. It is left out when the log holds none.

Three inputs:

- **`--publisher <url>`**: a Publisher with the logs store (`GET
  /api/v0/environments` lists `logs`). It reads the `queries` source of the
  server's `logs` package over REST, so each run has the time the server
  recorded it and no `--days` is needed. The store keeps what was asked, not
  the text: a named query or view is rebuilt from its name, and an ad-hoc
  query, or one that named givens (the store keeps their names, not their
  values), is left out and counted. When the workload is mostly ad-hoc
  queries, use `--publisher-log` at debug level instead.
- **`--publisher-log`**: a Publisher server log at debug level
  (`PUBLISHER_LOGGING_LEVEL=debug`). Each query request is logged with its
  body (`payload`: the query text or the named query, and the givens) and its
  model path in the URL. Only at debug level: at info the body is left out,
  and the access record, which is logged at info, never holds the query text.
- **`--rows`**: a JSONL file of executed queries from anywhere else, such as
  a host's request logs (the `query_executions` source of its logs
  package). Each line needs `query` (or `queryName` with an optional
  `sourceName`), `modelPath` and `package`, and may carry `givens`,
  `givenKeys` (given names without values), `count` and `surface` (what
  asked it: `dashboard`, `ai`; the same query from two surfaces stays two
  lines, so a replay can split its time by surface). `session`, `caller` (any
  ids) and `question` (what the person or the test asked) say who repeats what:
  below. `durationMs`, `version` (of the package) and `decision` (`bypassed`
  when the gates were skipped) are read for the logged time and the reuse, and
  `scannedBytes` (what the warehouse read for the run, 0 from its result
  cache) for what the log cost.

Every run counts, however often a question repeats: popular is not scheduled.
With sessions, each line also says in how many (`sessions`), how often in all
(`runs`), and its `group`: `likely_test` or `asked`. A likely test needs
evidence, written as `why_test`: its caller is one `--test-caller` names, or
the same question (the query's text when none is given) came in
`--repeated-sessions` sessions or more, either all from one caller in a log
that names others, or from one caller at near-even times (a few late or missing
runs aside), or from one caller with the same other questions each time, as
often as they come. It is a guess: the summary names the questions, and
`--test-question` and `--not-test-question` say what the owner knows. Such a
line also gives `count_once`, what it would count as one session of it.
`--likely-tests once` weighs it by that. A `dashboard` or `report` query repeats
by design, so only the owner's word marks one. The file holds no id and no
question.

`--reuse-windows 600,3600,86400` adds what reusing an answer for that many
seconds would have avoided, a line (`reuse`) and in total (`reuse()` has the
rule).

A query that names givens without their values cannot be replayed as it ran:
it is counted apart, never guessed. Its line has `givenKeys`, the names it still
needs, and the evaluation loop times it only with values a person set.
`--given NAME=VALUE` gives one here. A refused query (access denied, a
source not queryable: 403 or 404, or an `outcome` of `denied_*` or
`refused_*`) and a failed one (any other status not 2xx) are left out and
counted apart. Identical queries (same text, model and givens) are one line.

Each line's `logged` says the runs were counted, not typed: `runs` over
`days`, and, where the log holds bytes, `bytes` over the `bytes_runs` that
reported them and `cached_runs` (those that read 0). Its `log` says the same
of every run of the package that ended well, the ones left out included, so a
simulation can say what share of the cost it prices. `--run-times` adds when
each run started, in seconds from the first (`at`): a warehouse billed while
it runs costs less when its runs come together.

`count` is runs a day, which is how `simulate` reads it: the runs in the
window divided by the window's days. The window is `--days`, else the span of
the input's timestamps (`at` or `timestamp`), at least one day, counting the
rows that were left out too. Input with no
timestamps and no `--days` is refused: a count over an unknown window cannot
be made a rate. A summary goes to stderr.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import bisect
import datetime as dt
import functools
import json
import pathlib
import re
import sys
import urllib.parse
import statistics
from typing import Any, Iterable

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import publisher_client  # noqa: E402

ANSI = re.compile(r"\x1b\[[0-9;]*m")
QUERY_LINE = re.compile(
    r"POST /api/v0/environments/(?P<env>[^/\s]+)/packages/(?P<pkg>[^/\s]+)"
    r"/models/(?P<model>[^\s?]+?)/query(?:\?\S*)?\s+(?P<json>\{.*\})\s*$")


DAY_S = 86_400.0

# In how many sessions the same question makes it a scheduled one rather than people asking alike. Chosen by
# judgement, not measured.
REPEATED_SESSIONS = 5
# Surfaces whose queries repeat by design, and refresh on a timer.
TILES = ("dashboard", "report")
# When sessions come round like a timer's: this share of the gaps is within EVEN_WITHIN of the usual gap, or of two,
# three or more of it when runs are missing, and never further off than EVEN_WITHIN_S. A question that comes once a day
# (HABIT_FROM_S) may be a person's morning habit, so there only a timer's own exactness counts (HABIT_WITHIN_S). Under
# EVEN_FROM_S, whole minutes would look even by themselves. Chosen by judgement.
EVEN_SHARE = 0.8
EVEN_WITHIN = 0.1
EVEN_WITHIN_S = 600
HABIT_FROM_S = 72_000
HABIT_WITHIN_S = 60
EVEN_FROM_S = 120
# A test suite: a question that comes with SUITE_OTHERS others or more, as often as each of them, in EVEN_SHARE of its
# batches (sessions under BATCH_GAP_S apart) or, for runs with no pause between them, of its stretches of
# SUITE_STRETCH sessions, SUITE_STRETCHES of them or more. Popular questions come together too, but not equally often.
# A page that sends its queries together, and a person's round of a few questions, do come equally often: so a question
# of the same session is not another one, a row must say its `question`, and the questions that come with one another
# number SUITE_LEAST or more.
SUITE_OTHERS = 4
SUITE_LEAST = 12
BATCH_GAP_S = 60
SUITE_STRETCH = 10
SUITE_STRETCHES = 8


# What the evaluation loop writes into queries of its own: the always-true filter of a timed query (measure_replay.cold_query and
# cold_source), and the name of its row counts (simulate, reconcile_jobs). Its other queries carry nothing.
LOOPS_OWN = re.compile(r"'cold-[\w-]+' = 'cold-|\brows__ is count\(\)")


def refusal(status: int | None, outcome: str | None) -> str | None:
    """Why a query was left out, from its status and access-record outcome:
    `refused (...)` when the server refused it, `the query failed` when it
    ran and failed, None when it succeeded."""
    if outcome is not None and outcome not in ("ok", ""):
        if outcome.startswith(("denied", "refused")):
            return f"refused ({outcome})"
        return f"the query failed ({outcome})"
    if status is None or 200 <= status < 300:
        return None
    if status in (403, 404):
        return f"refused ({status})"
    return "the query failed"


def stamp(value: Any) -> float | None:
    """A timestamp as epoch seconds, or None."""
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return float(value) / (1000.0 if value > 1e11 else 1.0)
    try:
        t = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return (t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)).timestamp()


def number(value: Any) -> float | None:
    """A logged duration, or None."""
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return None


def window_days(items: Iterable[dict[str, Any]]) -> float | None:
    """The span of the items' timestamps in days, at least 1; None when none
    carries one."""
    ts = [t for t in (it.get("at") for it in items) if t is not None]
    if not ts:
        return None
    return max(1.0, (max(ts) - min(ts)) / DAY_S)


def per_day(lines: list[dict[str, Any]], days: float) -> list[dict[str, Any]]:
    """Each line's count as runs a day over a window of `days`."""
    return [{**w, **{k: round(w[k] / days, 4) for k in ("count", "count_once") if k in w}} for w in lines]


def quoted_identifier(name: str) -> str:
    """`name` as one Malloy identifier, backquoted, as the server quotes a
    named call (malloy_text.ts `quotedIdentifier`): `order-items` is a name,
    not a subtraction. A backslash and a backquote are escaped, a line break
    written as its escape."""
    text = name.replace("\\", "\\\\").replace("`", "\\`")
    text = text.replace("\n", "\\n").replace("\r", "\\r")
    return f"`{text}`"


def query_text(payload: dict[str, Any]) -> str | None:
    """The Malloy to replay: ad-hoc text as sent, a named query or view
    rebuilt as the server runs it, each name quoted."""
    if isinstance(payload.get("query"), str) and payload["query"].strip():
        return payload["query"]
    name = payload.get("queryName")
    if not isinstance(name, str) or not name:
        return None
    src = payload.get("sourceName")
    if isinstance(src, str) and src:
        return f"run: {quoted_identifier(src)} -> {quoted_identifier(name)}"
    return f"run: {quoted_identifier(name)}"


def from_publisher_log(lines: Iterable[str], package: str,
                       environment: str | None = None) -> Iterable[dict[str, Any]]:
    """A query line's model path is URL-encoded (`reports%2Fsales.malloy`) and
    may carry a query string (`?versionId=1.0.0`); both are read as the path."""
    for raw in lines:
        m = QUERY_LINE.search(ANSI.sub("", raw).rstrip("\n"))
        if not m or urllib.parse.unquote(m["pkg"]) != package:
            continue
        env = urllib.parse.unquote(m["env"])
        if environment is not None and env != environment:
            continue
        try:
            rec = json.loads(m["json"])
        except ValueError:
            continue
        at = stamp(rec.get("timestamp"))
        payload = rec.get("payload")
        if not isinstance(payload, dict):
            yield {"skip": "no request body (the log is not at debug level)", "at": at,
                   "environment": env}
            continue
        why = refusal(int(rec.get("statusCode") or 0), rec.get("outcome"))
        if why:
            yield {"skip": why, "at": at, "environment": env}
            continue
        yield {"query": query_text(payload), "modelPath": urllib.parse.unquote(m["model"]),
               "givens": payload.get("givens") or None, "count": 1, "environment": env,
               "at": at, "ms": number(rec.get("durationMs")),
               "version": payload.get("versionId") or (rec.get("query") or {}).get("versionId")}


# A Publisher with the logs store writes each query, tool call and table
# build it handles to publisher_data/logs/logs.duckdb and serves them as the
# `logs` package in the `logs` environment. These read it through the
# ordinary query route. Every row carries the store's own `event_id` and
# `recorded_at`, so a reader keys its rows on `event_id`, and pulling the
# same window twice adds nothing twice.
LOGS_ENVIRONMENT = "logs"
LOGS_PACKAGE = "logs"
LOGS_MODEL = "logs.malloy"
LOGS_PAGE = 1000


class LogsStoreMissing(RuntimeError):
    """The server answered 404 for the logs environment or package."""


def logs_missing_said(base: str, fallback: str) -> str:
    """The one-line fix for a server with no logs package to read."""
    return (f"{base} has no logs package to read (404 for environment `{LOGS_ENVIRONMENT}`, "
            f"package `{LOGS_PACKAGE}`): the logs store is off there (PUBLISHER_LOGS_ENABLED or "
            f"PUBLISHER_LOGS_PACKAGE_ENABLED is false), or the release is older than the store. Fix: read its log "
            f"instead, with {fallback}")


def malloy_literal(text: str) -> str:
    """A Malloy string literal, quotes included.

    Single quotes and backslashes are escaped rather than stripped: an id is an
    opaque token from a host, and silently rewriting one produces a query for a
    DIFFERENT row that returns data and looks like a success.
    """
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def logs_page_query(source: str, fields: list[str], where: str | None,
                    after: str | None, page: int) -> str:
    """One page of a logs `source`: rows after `after` in `event_id` order."""
    conds = ([f"({where})"] if where else []) + (
        [f"event_id > {malloy_literal(after)}"] if after is not None else [])
    return ("run: " + source + " -> {\n"
            + (f"  where: {' and '.join(conds)}\n" if conds else "")
            + f"  select: {', '.join(fields)}\n"
            + "  order_by: event_id\n"
            + f"  limit: {page}\n}}")


def logs_rows(base: str, source: str, fields: list[str], where: str | None = None,
              fallback: str = "--log", page: int | None = None) -> list[dict[str, Any]]:
    """Every row of `source` in the server's logs package, in `event_id` order.

    Pages on `event_id` with an explicit `limit:` a page, so a long history is
    never cut at the server's default row limit. `fields` must include
    `event_id`. Raises LogsStoreMissing, whose message is the fix and names
    `fallback`, when the server answers 404."""
    if "event_id" not in fields:
        raise ValueError("fields must include event_id: the pages are keyed on it")
    page = page or LOGS_PAGE
    url = f"{base.rstrip('/')}/api/v0/environments/{LOGS_ENVIRONMENT}/packages/{LOGS_PACKAGE}/models/{LOGS_MODEL}/query"
    out: list[dict[str, Any]] = []
    after = None
    while True:
        try:
            got = json.loads(publisher_client.send(url, {"query": logs_page_query(source, fields, where, after, page), "compactJson": True},
                                                   180, publisher_client.token_headers(url)))
        except publisher_client.CannotAsk as exc:
            if exc.status == 404:
                raise LogsStoreMissing(logs_missing_said(base, fallback)) from None
            raise
        batch = json.loads(got["result"])
        out.extend(batch)
        if len(batch) < page:
            return out
        after = batch[-1]["event_id"]


def from_store(base: str, package: str,
               environment: str | None = None) -> Iterable[dict[str, Any]]:
    """The package's queries from the server's logs store, as
    `from_publisher_log` reads the same requests."""
    where = f"`package` = {malloy_literal(package)}"
    if environment is not None:
        where += f" and environment = {malloy_literal(environment)}"
    fields = ["event_id", "recorded_at", "environment", "model_path", "query_name",
              "requested_source", "ad_hoc", "outcome", "status", "given_names", "version", "duration_ms", "decision",
              "scanned_bytes"]
    for r in logs_rows(base, "queries", fields, where=where,
                                      fallback="--publisher-log <its log at debug level>"):
        at = stamp(r.get("recorded_at"))
        # A left-out row keeps its environment: two environments are two
        # packages, whichever rows of them are kept.
        env = r.get("environment")
        why = refusal(r.get("status"), r.get("outcome"))
        if why:
            yield {"skip": why, "at": at, "environment": env}
            continue
        ran = {"scanned": number(r.get("scanned_bytes")), "ran": 1}
        if r.get("given_names"):
            text = {} if r.get("ad_hoc") or not r.get("query_name") else {
                "query": query_text({"queryName": r["query_name"], "sourceName": r.get("requested_source")}),
                "modelPath": r.get("model_path"), "count": 1, "givenKeys": sorted(r["given_names"]), "ms": number(r.get("duration_ms"))}
            yield {"skip": "names givens without their values", "at": at, "environment": env, **ran, **text}
            continue
        if r.get("ad_hoc") or not r.get("query_name"):
            yield {"skip": "ad-hoc query text is not in the logs store", "at": at,
                   "environment": env, **ran}
            continue
        yield {"query": query_text({"queryName": r["query_name"],
                                    "sourceName": r.get("requested_source")}),
               "modelPath": r.get("model_path"), "givens": None, "count": 1,
               "environment": r.get("environment"), "at": at, "ms": number(r.get("duration_ms")),
               "version": r.get("version"), "decision": r.get("decision"), "scanned": ran["scanned"]}


def from_rows(lines: Iterable[str], package: str, environment: str | None = None,
              fill: dict[str, Any] | None = None) -> Iterable[dict[str, Any]]:
    """`from_records` over a JSONL file's lines."""
    return from_records((json.loads(raw) for raw in lines if raw.strip()), package, environment, fill)


def from_records(records: Iterable[dict[str, Any]], package: str, environment: str | None = None,
                 fill: dict[str, Any] | None = None) -> Iterable[dict[str, Any]]:
    """Executed queries as items: a refused or failed one (`refusal`), or one
    naming givens without their values, is a left-out item that keeps its
    time, so the window counts it. `fill` (`--given`) gives those values: a
    run it has every missing one for is kept."""
    for r in records:
        if r.get("package") != package:
            continue
        if environment is not None and r.get("environment") not in (None, environment):
            continue
        at = stamp(r.get("at") or r.get("timestamp"))
        env = r.get("environment") or None
        status = r.get("status")
        why = refusal(int(status) if str(status or "").isdigit() else None,
                      r.get("outcome") or (status if isinstance(status, str) and not status.isdigit() else None))
        if why:
            yield {"skip": why, "at": at, "environment": env}
            continue
        missing = [k for k in r.get("givenKeys") or [] if (r.get("givens") or {}).get(k) is None]
        filled = {k: fill[k] for k in missing if k in fill} if fill else {}
        if len(filled) < len(set(missing)):
            yield {"skip": "names givens without their values", "at": at, "environment": env,
                   "scanned": number(r.get("scannedBytes")), "ran": int(r.get("count") or 1),
                   "query": query_text(r), "modelPath": r.get("modelPath"), "count": int(r.get("count") or 1), "surface": r.get("surface") or None,
                   "givens": {**{k: v for k, v in (r.get("givens") or {}).items() if v is not None}, **filled} or None,
                   "givenKeys": sorted(set(missing) - set(filled)), "ms": number(r.get("durationMs"))}
            continue
        yield {"query": query_text(r), "modelPath": r.get("modelPath"),
               "givens": {**(r.get("givens") or {}), **filled} or None, "count": int(r.get("count") or 1),
               **({"given_here": True} if filled else {}),
               "surface": r.get("surface") or None, "environment": r.get("environment") or None,
               "session": r.get("session") or None, "question": r.get("question") or None,
               "caller": r.get("caller") or None,
               "at": at, "ms": number(r.get("durationMs")), "version": r.get("version"),
               "decision": r.get("decision"), "scanned": number(r.get("scannedBytes"))}


LIKELY_TEST = "likely_test"


def usual_gap(times: list[float]) -> float:
    gaps = sorted(b - a for a, b in zip(sorted(times), sorted(times)[1:]))
    return gaps[len(gaps) // 2] if len(gaps) >= 3 else 0


def near_even(times: list[float]) -> bool:
    """Do these times come round like a timer's (EVEN_SHARE)?"""
    gaps, usual = [b - a for a, b in zip(sorted(times), sorted(times)[1:])], usual_gap(times)
    if usual < EVEN_FROM_S:
        return False
    off = HABIT_WITHIN_S if usual >= HABIT_FROM_S else min(EVEN_WITHIN * usual, EVEN_WITHIN_S)
    return sum(abs(g - max(1, round(g / usual)) * usual) <= off for g in gaps) >= EVEN_SHARE * len(gaps)


def suite_others(sessions: dict[str, dict[str, float]], many: int) -> dict[str, int]:
    """For each question, how many others come with it each time, as often as it does, in sessions of their own
    (SUITE_OTHERS). `sessions` is each question's sessions, with when each asked it."""
    times = {q: sorted(by.values()) for q, by in sessions.items() if len(by) >= many}
    batches: list[dict[str, int]] = []
    last = None
    for t, q in sorted((t, q) for q, ts in times.items() for t in ts):
        if last is None or t - last > BATCH_GAP_S:
            batches.append({})
        batches[-1][q] = batches[-1].get(q, 0) + 1
        last = t
    mine = {q: [b for b in batches if q in b] for q in times}

    @functools.cache
    def keeps_pace(q: str, p: str) -> bool:
        if 2 * len(sessions[q].keys() & sessions[p].keys()) >= len(sessions[q]):
            return False
        edges = times[q][::SUITE_STRETCH]
        stretches = list(zip(edges, edges[1:]))
        in_batch = sum(b.get(p) == b[q] for b in mine[q])
        in_stretch = sum(abs(bisect.bisect_left(times[p], z) - bisect.bisect_left(times[p], a) - SUITE_STRETCH) <= 1
                         for a, z in stretches)
        return any(len(of) >= least and n >= EVEN_SHARE * len(of) for n, of, least in (
            (in_batch, mine[q], many), (in_stretch, stretches, SUITE_STRETCHES)))
    # Both ways: a person's question asked about as often as a suite runs keeps pace with its tests by chance.
    others = {q: {p for p in times if p != q and keeps_pace(q, p) and keeps_pace(p, q)} for q in times}

    def together(q: str) -> set[str]:
        found, todo = {q}, [q]
        while todo:
            more = {p for p in others[todo.pop()] if len(others[p]) >= SUITE_OTHERS} - found
            found |= more
            todo += more
        return found
    return {q: len(ps) if len(ps) >= SUITE_OTHERS and len(together(q)) >= SUITE_LEAST else 0 for q, ps in others.items()}


def said_as(text: Any) -> str:
    """A question as it is compared: its case and spaces aside."""
    return " ".join(str(text or "").split()).casefold()


def grouped(items: list[dict[str, Any]], many: int = REPEATED_SESSIONS, test_callers: Iterable[str] = (),
            tests: Iterable[str] = (), not_tests: Iterable[str] = ()) -> list[dict[str, Any]]:
    """The items with their `group`: `likely_test`, with the evidence (`why_test`), or `asked`. A question that
    is only popular is `asked`: many sessions alone are no evidence. An item with no session has no group
    unless the owner names its caller or its question (`tests`, `not_tests`: how the question or the query starts)."""
    named = {str(c) for c in test_callers}
    is_test, is_not = tuple(map(said_as, tests)), tuple(map(said_as, not_tests))

    def asked(it: dict[str, Any]) -> str | None:
        if "skip" in it or not it.get("session") or it.get("surface") in TILES:
            return None
        return said_as(it.get("question") or it.get("query")) or None
    callers = {str(it["caller"]) for it in items if it.get("caller")}
    # question -> caller ("" when the row names none) -> session -> when it first asked
    seen: dict[str, dict[str, dict[str, Any]]] = {}
    for it in items:
        if asked(it):
            by = seen.setdefault(asked(it), {}).setdefault(str(it.get("caller") or ""), {})
            at, was = it.get("at"), by.get(str(it["session"]))
            by[str(it["session"])] = at if was is None else was if at is None else min(at, was)
    questions = {asked(it) for it in items if it.get("question")}
    others = {who: suite_others({q: by[who] for q, by in seen.items()
                                 if q in questions and who in by and None not in by[who].values()}, many)
              for who in {w for by in seen.values() for w in by}}

    @functools.cache
    def repeats(q: str, who: str) -> str | None:
        sessions = seen[q][who]
        if len(sessions) < many:
            return None
        times = [t for t in sessions.values() if t is not None]
        even = len(times) == len(sessions) and near_even(times)
        # One caller and once a day is as much a person's habit as a job's, unless a timer keeps it exact.
        if who and q in questions and len(seen[q]) == 1 and len(callers) > 1 and (even or usual_gap(times) < HABIT_FROM_S):
            return "one caller asks it every time"
        if even:
            return "it comes at near-even times"
        return ("it comes with the same other questions each time, as often as they do"
                if others[who].get(q, 0) >= SUITE_OTHERS else None)

    def evidence(it: dict[str, Any]) -> str | None:
        says = [said_as(it.get(k)) for k in ("question", "query")]
        if any(x.startswith(is_not) for x in says):
            return None
        if any(x.startswith(is_test) for x in says):
            return "the owner names it a test"
        if str(it.get("caller") or "") in named:
            return "its caller is named a test"
        return repeats(asked(it), str(it.get("caller") or "")) if asked(it) else None

    out = []
    for it in items:
        why = None if "skip" in it else evidence(it)
        out.append({**it, "group": LIKELY_TEST, "why_test": why} if why else
                   {**it, "group": "asked"} if asked(it) else it)
    return out


def timed_words(items: list[dict[str, Any]]) -> str:
    """The figures of these runs, from the durations the log holds."""
    ms = sorted((it["ms"], it["count"]) for it in items if it.get("ms") is not None)
    runs, timed = sum(it["count"] for it in items), sum(n for _, n in ms)
    if not timed:
        return f"{runs} runs, none with a logged time"

    def at(share: float) -> float:
        upto = 0
        for value, n in ms:
            upto += n
            if upto >= share * timed:
                break
        return value
    return (f"{runs} runs, {logged_s(sum(v * n for v, n in ms))} of logged time, "
            f"{sum(n for v, n in ms if v > 1000) / timed:.0%} over 1 second, p50 {at(.5):,.0f} ms, p95 {at(.95):,.0f} ms"
            + (f" ({runs - timed} runs have no logged time)" if runs > timed else ""))


def logged_s(ms: float) -> str:
    return f"{ms / 1000:,.1f} s"


def automated_lines(items: list[dict[str, Any]]) -> list[str]:
    """The logged figures with and without the likely automated runs, which questions those are, and what follows."""
    kept = [it for it in items if "skip" not in it]
    auto = [it for it in kept if it.get("group") == LIKELY_TEST]
    runs = sum(it["count"] for it in kept)
    unknown = sum(it["count"] for it in kept if not it.get("group") and not it.get("session"))
    # No session is no evidence either way: never let such a run read as one a person asked.
    cannot = ([f"likely automated runs: cannot say for {unknown} of the {runs} runs, which name no session"]
              if unknown else [])
    if not auto:
        return ([f"in the log: {timed_words(kept)}"] if any(it.get("ms") is not None for it in kept) else []) + cannot
    total = lambda of: sum((it.get("ms") or 0) * it["count"] for it in of)  # noqa: E731
    out = [f"in the log, every run: {timed_words(kept)}",
           f"in the log, without likely automated runs: "
           f"{timed_words([it for it in kept if it.get('group') != LIKELY_TEST])}"]
    by: dict[str, list[dict[str, Any]]] = {}
    for it in auto:
        by.setdefault(" ".join(str(it.get("question") or it.get("query")).split()), []).append(it)
    out.append(f"likely automated, a guess ({len(by)} questions). The owner says which are tests: --not-test-question "
               f"\"<how it starts>\" takes one out, --test-question adds one:")
    top = sorted(by.items(), key=lambda kv: (-total(kv[1]), -len(kv[1])))
    out += [f"  {q[:80]}: {sum(it['count'] for it in of)} runs in {len({it.get('session') for it in of})} sessions, "
            f"{logged_s(total(of))}; {of[0]['why_test']}" for q, of in top[:5]]
    if len(top) > 5:
        out.append(f"  and {len(top) - 5} more")
    if total(auto) > total(kept) / 2:
        out.append(f"MOST OF THE LOGGED TIME IS LIKELY AUTOMATED ({total(auto) / total(kept):.0%}). Ask the owner; when "
                   f"it is, a cheaper check or a longer interval saves that time with no table")
    return out + cannot


RELATIVE = re.compile(r"\b(?:now|today|yesterday|tomorrow|ago|current_(?:date|time|timestamp))\b|"
                      r"\b(?:last|this|next)\s+(?:\d+\s+)?(?:complete\s+)?(?:second|minute|hour|day|week|month|quarter|"
                      r"year)s?\b", re.I)
NOT_COUNTED_GIVEN = "a given is logged without its value"


def uncounted(it: dict[str, Any]) -> str | None:
    """Why the log cannot say whether this run's answer could have been a reused one, or None."""
    if "skip" in it:
        return NOT_COUNTED_GIVEN if it["skip"] == "names givens without their values" else it["skip"]
    if it.get("given_here"):
        return "its givens were filled by --given, not logged"
    # The server writes [REDACTED] for a given whose name looks like a secret's: two values would read the same.
    if any(v is None or v == "[REDACTED]" for v in (it.get("givens") or {}).values()):
        return NOT_COUNTED_GIVEN
    if not it.get("query") or not it.get("modelPath"):
        return "no query text or model path"
    if it["count"] != 1:
        return "one row stands for several runs"
    return "no time or no duration is logged" if it.get("at") is None or it.get("ms") is None else None


def reuse(items: list[dict[str, Any]], window: float) -> dict[int, float]:
    """The runs a reused answer would have avoided, by their place in `items`, each with its own logged ms.

    A key is the query text, the model path, the package version, every given's value and, when logged, whether the
    gates were skipped. Its first run starts a window. A later one is avoided when it started after that run finished
    and within `window` seconds of it; one that started past the window runs, and starts the next. A log's time may be
    a run's start (a host's) or its end (Publisher's), so each comparison must hold read either way. A failed or refused
    run is left out, and so is one the log cannot place (uncounted)."""
    firsts: dict[str, dict[str, Any]] = {}
    out: dict[int, float] = {}
    for i, it in sorted(((i, it) for i, it in enumerate(items) if not uncounted(it)), key=lambda x: x[1]["at"]):
        key = json.dumps([it.get(k) for k in ("query", "modelPath", "environment", "version", "givens")]
                         + [it.get("decision") == "bypassed" if it.get("decision") else None], sort_keys=True)
        was = firsts.setdefault(key, it)
        gap, ran = it["at"] - was["at"], sorted((it["ms"] / 1000, was["ms"] / 1000))
        if was is it or gap < ran[1]:
            continue        # the first run, or one that may have started before the first had finished
        if gap - ran[0] <= window:
            out[i] = it["ms"]
        else:
            firsts[key] = it
    return out


def with_reuse(items: list[dict[str, Any]], windows: list[int]) -> list[dict[str, Any]]:
    """The items, each with `avoided`: its ms for each window it would have been avoided in."""
    by = {w: reuse(items, w) for w in windows}
    return [it if "skip" in it else {**it, "countable": not uncounted(it),
                                     "avoided": {str(w): by[w].get(i) for w in windows}} for i, it in enumerate(items)]


def reuse_lines(items: list[dict[str, Any]], lines: list[dict[str, Any]], windows: list[int]) -> list[str]:
    """What the summary says of reused answers (reuse)."""
    ran = [it for it in items if not str(it.get("skip") or "").startswith(("refused", "the query failed"))]
    people = [it for it in ran if it.get("group") != LIKELY_TEST]
    why: dict[str, int] = {}
    for it in ran:
        if uncounted(it):
            why[uncounted(it)] = why.get(uncounted(it), 0) + it.get("count", 1)

    def said(of: list[dict[str, Any]], w: int) -> str:
        got, n = reuse(of, w), sum(it.get("count", 1) for it in of)
        can = sum(it.get("count", 1) for it in of if not uncounted(it))
        if n and not can:
            return f"cannot say, since none of the {n} logged runs can be counted"
        return (f"{len(got)} of " + (f"{n} logged runs" if can == n else f"the {can} runs that can be counted ({n} logged)")
                + f", {logged_s(sum(got.values()))}")
    out = ["repeated answers (counted in the log): runs of the same query, givens and version that would not reach "
           "the warehouse if an answer were reused for"]
    out += [f"  {w} s: {said(ran, w)}" + (f"; without likely automated runs, {said(people, w)}"
                                          if len(people) < len(ran) else "") for w in windows]
    if why:
        out.append("  not counted, since the log cannot say: "
                   + "; ".join(f"{n} runs, {x}" for x, n in sorted(why.items(), key=lambda kv: -kv[1])))
    last = str(windows[-1])
    top = sorted((w for w in lines if w["reuse"]["avoided"][last]["runs"]), key=lambda w: -w["reuse"]["avoided"][last]["ms"])
    out += [f"  {' '.join(w['query'].split())[:80]}: "
            f"{w['reuse']['avoided'][last]['runs']} of {w['reuse']['logged_runs']} logged runs within {last} s, "
            f"{logged_s(w['reuse']['avoided'][last]['ms'])}"
            + (" (LIKELY AUTOMATED)" if w.get("group") == LIKELY_TEST else "")
            + (" (it reads the current time or a relative date: a reused answer is for the earlier time)"
               if w.get("relative_date") else "") for w in top[:5]]
    counted = [it for it in ran if not uncounted(it)]
    for field, what in (("version", "package version"), ("decision", "decision (whether the gates were skipped)")):
        if n := sum(1 for it in counted if not it.get(field)):
            out.append(f"  {n} of the {len(counted)} counted runs name no {what}, so runs that differ in it count as one")
    return out + [
        "  a log can leave out a given: standard logs keep the values of #(secure) givens only, and omit one whose gate "
        "is in another model. Compare the names with the model's givens before you quote these",
        "  this belongs in the application that calls Publisher, which reuses no answer itself: check the caller's access "
        "first, key on every given, and record the read there, since a reused answer writes no access record",
        "  never add it to what a table saves on the same query"]


def weighed(w: dict[str, Any], tests: str) -> dict[str, Any]:
    """A line with what it ran in all (`runs`) beside the `count` it is weighed by, and for a likely test
    what one session of it is (`count_once`), which is its `count` when `tests` is `once`."""
    if not w.get("sessions"):
        return w
    if w.get("group") != LIKELY_TEST:
        return {**w, "runs": w["count"]}
    once = w["count"] / w["sessions"]
    return {**w, "runs": w["count"], "count": once if tests == "once" else w["count"], "count_once": once}


def counted(items: list[dict[str, Any]], days: float) -> dict[str, Any]:
    """What the log says of these runs: how many over `days`, and, of those that reported their bytes, how many
    bytes and how many runs read none (the warehouse's result cache answered them)."""
    of = [(it.get("scanned"), it.get("count") or it.get("ran") or 0) for it in items]
    said = [(b, n) for b, n in of if b is not None]
    return {"runs": sum(n for _, n in of), "days": days,
            **({"bytes": round(sum(b * n for b, n in said)), "bytes_runs": sum(n for _, n in said),
                "cached_runs": sum(n for b, n in said if b == 0)} if said else {})}


def with_logged(lines: list[dict[str, Any]], runs: list[list[dict[str, Any]]], items: list[dict[str, Any]],
                days: float, times: bool) -> list[dict[str, Any]]:
    """Each line with its `logged`: its own `runs`, and the whole log's (`log`). With `times`, when each run started
    (`at`), in seconds from the log's first; left out when a row stands for several runs or names no time."""
    log = counted([it for it in items if "skip" not in it or it.get("ran")], days)
    first = min((it["at"] for it in items if it.get("at") is not None), default=0.0)
    out = []
    for line, its in zip(lines, runs):
        known = times and all(it.get("at") is not None and it["count"] == 1 for it in its)
        took = [it["ms"] for it in its if it.get("ms") is not None]
        out.append({**line, **({"loggedMs": round(statistics.median(took), 1)} if took else {}), "logged": {**counted(its, days), "log": log,
                                       **({"at": sorted(round(it["at"] - first, 1) for it in its)} if known else {})}})
    return out


def workload(items: Iterable[dict[str, Any]], runs: list[list[dict[str, Any]]] | None = None
             ) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """(one line per distinct query with its count, most frequent first;
    how many of each kind were left out). `runs`, a list to fill, gets the
    logged runs each line stands for, in the lines' order."""
    merged: dict[tuple[str, ...], dict[str, Any]] = {}
    sessions: dict[tuple[str, ...], set[str]] = {}
    logged: dict[tuple[str, ...], list[dict[str, Any]]] = {}
    skipped: dict[str, int] = {}
    for it in items:
        if "skip" in it:
            skipped[it["skip"]] = skipped.get(it["skip"], 0) + 1
            continue
        if not it.get("query") or not it.get("modelPath"):
            skipped["no query text or model path"] = skipped.get("no query text or model path", 0) + 1
            continue
        key = (it["query"], it["modelPath"], json.dumps([it.get("givens"), it.get("givenKeys")], sort_keys=True),
               it.get("surface") or "", it.get("environment") or "", it.get("group") or "", it.get("why_test") or "")
        if it.get("session"):
            sessions.setdefault(key, set()).add(str(it["session"]))
        if key in merged:
            merged[key]["count"] += it["count"]
            if it.get("given_here"):
                merged[key]["given_here"] = True
        else:
            # The environment keeps two packages of one name apart; it is not
            # a field the replay reads. A session's id and what was asked in it
            # stay here: the file says only how many there were.
            merged[key] = {k: v for k, v in it.items()
                           if v is not None and k not in ("environment", "at", "session", "question", "caller", "ms",
                                                          "version", "decision", "countable", "avoided", "scanned")}
            if RELATIVE.search(re.sub(r"(?m)(?://|--).*$", "", it["query"])):
                merged[key]["relative_date"] = True
        logged.setdefault(key, []).append(it)
        if "avoided" in it:
            r = merged[key].setdefault("reuse", {"logged_runs": 0, "counted_runs": 0, "avoided": {
                w: {"runs": 0, "ms": 0.0} for w in it["avoided"]}})
            r["logged_runs"] += it["count"]
            r["counted_runs"] += it["count"] if it["countable"] else 0
            for w, ms in it["avoided"].items():
                if ms is not None:
                    r["avoided"][w] = {"runs": r["avoided"][w]["runs"] + 1, "ms": round(r["avoided"][w]["ms"] + ms, 1)}
    for key, ids in sessions.items():
        merged[key]["sessions"] = len(ids)
    order = sorted(merged, key=lambda k: (-merged[k]["count"], merged[k]["query"]))
    if runs is not None:
        runs += [logged[k] for k in order]
    return [merged[k] for k in order], skipped


def given_values(said: list[str]) -> dict[str, Any]:
    """`NAME=VALUE` flags as givens. A value that reads as a JSON number, true, false or list is one; anything
    else is the text as written, and `NAME='"5"'` is the text 5."""
    out: dict[str, Any] = {}
    for one in said:
        name, eq, value = one.partition("=")
        if not eq or not re.fullmatch(r"[A-Za-z_]\w*", name.strip()):
            raise ValueError(f"Invalid --given {one!r}: expected NAME=VALUE, the given's name without $. "
                             f"Fix: --given REGION=EU")
        try:
            read = json.loads(value)
        except ValueError:
            read = value
        out[name.strip()] = value if read is None or isinstance(read, dict) else read
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__.split("\n")[0],
        epilog="Use --publisher for a server with the logs store when the workload is named "
               "queries and views; it times each run. Use --publisher-log (debug level) for "
               "ad-hoc queries, queries with givens, or a server without the store.")
    ap.add_argument("--package", required=True, help="the package whose queries to keep")
    ap.add_argument("--environment", default=None,
                    help="the environment whose package that is. Required when the logs hold "
                         "a package of that name in more than one environment")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--publisher", metavar="URL",
                     help="the server's REST address, such as http://localhost:4000; reads its "
                          "logs store (the `logs` package)")
    src.add_argument("--publisher-log", help="a Publisher server log at debug level")
    src.add_argument("--rows", help="a JSONL file of executed queries")
    ap.add_argument("--days", type=float, default=None,
                    help="the window the input covers, in days; `count` is runs over it a day. "
                         "Default: the span of the input's timestamps, at least one day")
    ap.add_argument("--given", action="append", default=[], metavar="NAME=VALUE",
                    help="a given's value for every line that has no givens, or names it without a value, "
                         "repeatable. Logs keep no given values, so on a model whose sources need one each replayed query is refused without "
                         "this. Name a value a real caller has: the times are that caller's")
    ap.add_argument("--likely-tests", choices=("count", "once"), default="count",
                    help="how to weigh a question the log shows to be a scheduled test: `count` (every run, the "
                         "default) or `once` (one session of it). Needs --rows with a `session`; both counts are "
                         "written either way")
    ap.add_argument("--test-caller", action="append", default=[], metavar="CALLER",
                    help="a `caller` of the rows whose queries are tests, repeatable")
    ap.add_argument("--test-question", action="append", default=[], metavar="TEXT",
                    help="how a question (or a query's text) that is a test starts, repeatable: the owner's word")
    ap.add_argument("--not-test-question", action="append", default=[], metavar="TEXT",
                    help="how one that is not a test starts, repeatable. It wins over every other sign")
    ap.add_argument("--reuse-windows", default=None, metavar="SECONDS,...",
                    help="also count the runs and the logged time an answer reused for this long would have avoided, such "
                         "as 600,3600,86400")
    ap.add_argument("--run-times", action="store_true",
                    help="also write when each run started, in seconds from the log's first. Only a warehouse billed "
                         "while it runs needs it")
    ap.add_argument("--repeated-sessions", type=int, default=REPEATED_SESSIONS, metavar="N",
                    help="in how many sessions a question must come before its caller or its timing can mark it a "
                         f"likely test. Default {REPEATED_SESSIONS}")
    a = ap.parse_args(argv)
    if a.repeated_sessions < 2:
        print(f"Invalid --repeated-sessions: expected 2 or more, got {a.repeated_sessions}. Fix: leave it out",
              file=sys.stderr)
        return 2
    try:
        givens = given_values(a.given)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 2
    windows = [w.strip() for w in a.reuse_windows.split(",")] if a.reuse_windows is not None else []
    if not all(re.fullmatch(r"[1-9]\d*", w) for w in windows):
        print(f"Invalid --reuse-windows: expected whole seconds above 0, got {a.reuse_windows!r}. "
              f"Fix: --reuse-windows 600,3600,86400", file=sys.stderr)
        return 2
    if a.days is not None and not a.days > 0:
        print(f"Invalid --days: expected a number of days above 0, got {a.days:g}. Fix: --days 7",
              file=sys.stderr)
        return 2
    if a.publisher:
        try:
            items = list(from_store(a.publisher, a.package, a.environment))
        except LogsStoreMissing as exc:
            print(exc, file=sys.stderr)
            return 2
    else:
        with open(a.publisher_log or a.rows, encoding="utf-8", errors="replace") as f:
            items = list(from_publisher_log(f, a.package, a.environment) if a.publisher_log
                         else from_rows(f, a.package, a.environment, givens))
    items = [{"skip": "sent by the evaluation loop", "at": it.get("at"), "environment": it.get("environment")}
             if LOOPS_OWN.search(it.get("query") or "") else it for it in items]
    # Two packages of one name in two environments are two packages: their
    # queries are not one workload.
    envs = sorted({it["environment"] for it in items if it.get("environment")})
    if a.environment is None and len(envs) > 1:
        print(f"Invalid --package {a.package!r}: the logs hold it in {len(envs)} environments "
              f"({', '.join(envs)}), which are different packages. Fix: add --environment {envs[0]}",
              file=sys.stderr)
        return 2
    if givens:
        items = [it if "skip" in it or it.get("givens") else {**it, "givens": givens, "given_here": True}
                 for it in items]
    items = grouped(items, a.repeated_sessions, a.test_caller, a.test_question, a.not_test_question)
    windows = sorted({int(w) for w in windows})
    runs: list[list[dict[str, Any]]] = []
    lines, skipped = workload(with_reuse(items, windows) if windows else items, runs)
    # What names givens without their values: the same lines, each with the names it still needs.
    wait_runs: list[list[dict[str, Any]]] = []
    waits, _ = workload([{k: v for k, v in it.items() if k not in ("skip", "ran")} for it in items if it.get("skip") and it.get("query")], wait_runs)
    given_to = sum(1 for w in lines if w.pop("given_here", False))
    # Every row's time, a left-out one's included: the window is how long the
    # logs cover, and a run of named views among mostly ad-hoc traffic is still
    # that many runs over the whole window.
    days = a.days or window_days(items)
    if (lines or waits) and days is None:
        print("Invalid input: no query carries a timestamp, so the window it covers is unknown and "
              "its counts cannot be made runs a day. Fix: pass --days <the window in days>",
              file=sys.stderr)
        return 2
    lines = with_logged(lines, runs, items, days or 1.0, a.run_times)
    total = sum(w["count"] for w in lines)
    out = sorted((weighed(w, a.likely_tests) for w in lines), key=lambda w: -w["count"])
    for w in per_day(out + with_logged(waits, wait_runs, items, days or 1.0, a.run_times), days or 1.0):
        print(json.dumps(w))
    refused = sum(n for why, n in skipped.items() if why.startswith("refused"))
    # One query is on a line of its own for each surface and group its runs fall in: it is one query.
    distinct = len({(w["query"], w["modelPath"], json.dumps(w.get("givens"), sort_keys=True)) for w in lines})
    print(f"{distinct} distinct queries ({total} runs over {days or 0:g} days"
          + (", from --days" if a.days else ", from the timestamps") + f") on {a.package}"
          + f"; {refused} refused"
          + "".join(f"; left out {n}: {why}" for why, n in sorted(skipped.items())), file=sys.stderr)
    if lines and "bytes" in (log := lines[0]["logged"]["log"]):
        print(f"the warehouse read {log['bytes'] / log['days'] / 1e9:,.3g} GB a day for {log['bytes_runs']} of the "
              f"{log['runs']} runs that ended well, on lines or left out; {log['cached_runs'] / (log['bytes_runs'] or 1):.0%} of "
              f"them read 0 bytes (its result cache answered)", file=sys.stderr)
    tests = [w for w in lines if w.get("group") == LIKELY_TEST]
    if tests:
        why = "; ".join(sorted({w["why_test"] for w in tests}))
        print(f"{len(tests)} of the queries look like a scheduled test ({why}): {sum(w['count'] for w in tests)} of the "
              f"{total} runs, {sum(w['count'] / (w.get('sessions') or 1) for w in tests):g} counted as one session each. "
              + ("Every run is weighed. To weigh each as one session: --likely-tests once" if a.likely_tests == "count"
                 else "Each is weighed as one session (--likely-tests once); `runs` keeps every run"), file=sys.stderr)
    print("\n".join(automated_lines(items) + (reuse_lines(items, lines, windows) if windows else [])), file=sys.stderr)
    if givens:
        print(f"--given {', '.join(givens)} was given to {given_to} of {len(lines)} lines, which had no givens or named "
              f"them without a value; their times are for that caller", file=sys.stderr)
    if waits:
        names = ", ".join(sorted({k for w in waits for k in w["givenKeys"]}))
        print(f"{len(waits)} queries ({sum(w['count'] for w in waits)} runs) name givens whose values the log does not hold: {names}. Their lines "
              f"say so in `givenKeys`. The evaluation loop times them once `givens` under [speed] holds a value for each", file=sys.stderr)
    if not lines and skipped.get("no request body (the log is not at debug level)"):
        print("Fix: restart Publisher with PUBLISHER_LOGGING_LEVEL=debug for the capture window",
              file=sys.stderr)
    if skipped.get("ad-hoc query text is not in the logs store"):
        print("To replay the ad-hoc queries too: run Publisher with PUBLISHER_LOGGING_LEVEL=debug "
              "for the capture window and read its log with --publisher-log", file=sys.stderr)
    return 0 if lines or waits else 1


if __name__ == "__main__":
    sys.exit(main())
