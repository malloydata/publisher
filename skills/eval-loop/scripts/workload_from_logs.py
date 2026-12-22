#!/usr/bin/env python3
"""Turn query logs into a workload file a query replay can time. Stdlib only.

  python3 workload_from_logs.py --package storefront --publisher http://localhost:4000 > workload.jsonl
  python3 workload_from_logs.py --package storefront --publisher-log server.log > workload.jsonl
  python3 workload_from_logs.py --package storefront --rows executions.jsonl > workload.jsonl
  python3 eval.py query-replay --set <set-dir> --queries workload.jsonl --label perf-01

Step 2 of the optimization loop (reference/optimization-loop.md), for speed:
the queries people actually ran, each with how often it ran, in the format
`query-replay --queries` reads (one JSON object per line: `query`, `count`,
`modelPath`, `givens`, and `surface` when the rows name one).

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
  below.

Every run counts, however often a question repeats: popular is not scheduled.
With sessions, each line also says in how many (`sessions`), how often in all
(`runs`), and its `group`: `likely_test` or `asked`. A likely test needs
evidence, written as `why_test`: its caller is one `--test-caller` names, or
the same question (the query's text when none is given) came in
`--repeated-sessions` sessions or more, either all from one caller in a log
that names others, or from one caller at near-even times. Such a line also
gives `count_once`, what it would count as one session of it. `--likely-tests
once` weighs it by that. A `dashboard` or `report` query repeats by design, so
only `--test-caller` marks one. Ids and questions are not written.

A query that names givens without their values cannot be replayed as it ran:
it is left out and counted, never guessed. A refused query (access denied, a
source not queryable: 403 or 404, or an `outcome` of `denied_*` or
`refused_*`) and a failed one (any other status not 2xx) are left out and
counted apart. Identical queries (same text, model and givens) are one line.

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
import datetime as dt
import json
import pathlib
import re
import sys
import urllib.parse
from typing import Any, Iterable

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
# How far a gap between two sessions may be from the usual gap and still be a timer's.
EVEN_WITHIN = 0.1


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
               "at": at}


def logs_client():
    """publisher_rest, which reads the logs store. Imported only for
    --publisher, so the other two inputs need nothing beside this file."""
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                           / "eval-answer" / "scripts"))
    import publisher_rest
    return publisher_rest


def from_store(base: str, package: str,
               environment: str | None = None) -> Iterable[dict[str, Any]]:
    """The package's queries from the server's logs store, as
    `from_publisher_log` reads the same requests."""
    publisher_rest = logs_client()
    where = f"`package` = {publisher_rest.malloy_literal(package)}"
    if environment is not None:
        where += f" and environment = {publisher_rest.malloy_literal(environment)}"
    fields = ["event_id", "recorded_at", "environment", "model_path", "query_name",
              "requested_source", "ad_hoc", "outcome", "status", "given_names"]
    for r in publisher_rest.logs_rows(base, "queries", fields, where=where,
                                      fallback="--publisher-log <its log at debug level>"):
        at = stamp(r.get("recorded_at"))
        # A left-out row keeps its environment: two environments are two
        # packages, whichever rows of them are kept.
        env = r.get("environment")
        why = refusal(r.get("status"), r.get("outcome"))
        if why:
            yield {"skip": why, "at": at, "environment": env}
            continue
        if r.get("given_names"):
            yield {"skip": "names givens without their values", "at": at, "environment": env}
            continue
        if r.get("ad_hoc") or not r.get("query_name"):
            yield {"skip": "ad-hoc query text is not in the logs store", "at": at,
                   "environment": env}
            continue
        yield {"query": query_text({"queryName": r["query_name"],
                                    "sourceName": r.get("requested_source")}),
               "modelPath": r.get("model_path"), "givens": None, "count": 1,
               "environment": r.get("environment"), "at": at}


def from_rows(lines: Iterable[str], package: str,
              environment: str | None = None) -> Iterable[dict[str, Any]]:
    """`from_records` over a JSONL file's lines."""
    return from_records((json.loads(raw) for raw in lines if raw.strip()), package, environment)


def from_records(records: Iterable[dict[str, Any]], package: str,
                 environment: str | None = None) -> Iterable[dict[str, Any]]:
    """Executed queries as items: a refused or failed one (`refusal`), or one
    naming givens without their values, is a left-out item that keeps its
    time, so the window counts it. build_set.py reads production queries
    through this too: one rule for what is left out and how the window is
    counted."""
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
        if r.get("givenKeys") and not r.get("givens"):
            yield {"skip": "names givens without their values", "at": at, "environment": env}
            continue
        yield {"query": query_text(r), "modelPath": r.get("modelPath"),
               "givens": r.get("givens") or None, "count": int(r.get("count") or 1),
               "surface": r.get("surface") or None, "environment": r.get("environment") or None,
               "session": r.get("session") or None, "question": r.get("question") or None,
               "caller": r.get("caller") or None,
               "at": at}


LIKELY_TEST = "likely_test"


def near_even(times: list[float]) -> bool:
    """Do these times come round like a timer's: every gap close to the middle one (EVEN_WITHIN)?"""
    gaps = sorted(b - a for a, b in zip(sorted(times), sorted(times)[1:]))
    usual = gaps[len(gaps) // 2] if len(gaps) >= 3 else 0
    return usual > 0 and all(abs(g - usual) <= EVEN_WITHIN * usual for g in gaps)


def grouped(items: list[dict[str, Any]], many: int = REPEATED_SESSIONS,
            test_callers: Iterable[str] = ()) -> list[dict[str, Any]]:
    """The items with their `group`: `likely_test`, with the evidence (`why_test`), or `asked`. A question that
    is only popular is `asked`: many sessions alone are no evidence. An item with no session has no group
    unless its caller is named a test."""
    named = {str(c) for c in test_callers}

    def asked(it: dict[str, Any]) -> str | None:
        if "skip" in it or not it.get("session") or it.get("surface") in TILES:
            return None
        return " ".join(str(it.get("question") or it.get("query") or "").split()).casefold() or None
    callers = {str(it["caller"]) for it in items if it.get("caller")}
    # question -> caller ("" when the row names none) -> session -> when it first asked
    seen: dict[str, dict[str, dict[str, Any]]] = {}
    for it in items:
        if asked(it):
            by = seen.setdefault(asked(it), {}).setdefault(str(it.get("caller") or ""), {})
            at, was = it.get("at"), by.get(str(it["session"]))
            by[str(it["session"])] = at if was is None else was if at is None else min(at, was)

    def evidence(it: dict[str, Any]) -> str | None:
        who = str(it.get("caller") or "")
        if who and who in named:
            return "its caller is named a test"
        sessions = seen[asked(it)][who] if asked(it) else {}
        if len(sessions) < many:
            return None
        if who and len(seen[asked(it)]) == 1 and len(callers) > 1:
            return "one caller asks it every time"
        times = [t for t in sessions.values() if t is not None]
        return "it comes at near-even times" if len(times) == len(sessions) and near_even(times) else None

    out = []
    for it in items:
        why = None if "skip" in it else evidence(it)
        out.append({**it, "group": LIKELY_TEST, "why_test": why} if why else
                   {**it, "group": "asked"} if asked(it) else it)
    return out


def weighed(w: dict[str, Any], tests: str) -> dict[str, Any]:
    """A line with what it ran in all (`runs`) beside the `count` it is weighed by, and for a likely test
    what one session of it is (`count_once`), which is its `count` when `tests` is `once`."""
    if not w.get("sessions"):
        return w
    if w.get("group") != LIKELY_TEST:
        return {**w, "runs": w["count"]}
    once = w["count"] / w["sessions"]
    return {**w, "runs": w["count"], "count": once if tests == "once" else w["count"], "count_once": once}


def workload(items: Iterable[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """(one line per distinct query with its count, most frequent first;
    how many of each kind were left out)."""
    merged: dict[tuple[str, ...], dict[str, Any]] = {}
    sessions: dict[tuple[str, ...], set[str]] = {}
    skipped: dict[str, int] = {}
    for it in items:
        if "skip" in it:
            skipped[it["skip"]] = skipped.get(it["skip"], 0) + 1
            continue
        if not it.get("query") or not it.get("modelPath"):
            skipped["no query text or model path"] = skipped.get("no query text or model path", 0) + 1
            continue
        key = (it["query"], it["modelPath"], json.dumps(it.get("givens"), sort_keys=True),
               it.get("surface") or "", it.get("environment") or "", it.get("group") or "", it.get("why_test") or "")
        if it.get("session"):
            sessions.setdefault(key, set()).add(str(it["session"]))
        if key in merged:
            merged[key]["count"] += it["count"]
        else:
            # The environment keeps two packages of one name apart; it is not
            # a field the replay reads. A session's id and what was asked in it
            # stay here: the file says only how many there were.
            merged[key] = {k: v for k, v in it.items()
                           if v is not None and k not in ("environment", "at", "session", "question", "caller")}
    for key, ids in sessions.items():
        merged[key]["sessions"] = len(ids)
    out = sorted(merged.values(), key=lambda w: (-w["count"], w["query"]))
    return out, skipped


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
                    help="a given's value for every line that has no givens, repeatable. Logs keep no given "
                         "values, so on a model whose sources need one each replayed query is refused without "
                         "this. Name a value a real caller has: the times are that caller's")
    ap.add_argument("--likely-tests", choices=("count", "once"), default="count",
                    help="how to weigh a question the log shows to be a scheduled test: `count` (every run, the "
                         "default) or `once` (one session of it). Needs --rows with a `session`; both counts are "
                         "written either way")
    ap.add_argument("--test-caller", action="append", default=[], metavar="CALLER",
                    help="a `caller` of the rows whose queries are tests, repeatable")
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
    if a.days is not None and not a.days > 0:
        print(f"Invalid --days: expected a number of days above 0, got {a.days:g}. Fix: --days 7",
              file=sys.stderr)
        return 2
    if a.publisher:
        try:
            items = list(from_store(a.publisher, a.package, a.environment))
        except logs_client().LogsStoreMissing as exc:
            print(exc, file=sys.stderr)
            return 2
    else:
        with open(a.publisher_log or a.rows, encoding="utf-8", errors="replace") as f:
            items = list(from_publisher_log(f, a.package, a.environment) if a.publisher_log
                         else from_rows(f, a.package, a.environment))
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
    lines, skipped = workload(grouped(items, a.repeated_sessions, a.test_caller))
    given_to = sum(1 for w in lines if w.pop("given_here", False))
    # Every row's time, a left-out one's included: the window is how long the
    # logs cover, and a run of named views among mostly ad-hoc traffic is still
    # that many runs over the whole window.
    days = a.days or window_days(items)
    if lines and days is None:
        print("Invalid input: no query carries a timestamp, so the window it covers is unknown and "
              "its counts cannot be made runs a day. Fix: pass --days <the window in days>",
              file=sys.stderr)
        return 2
    total = sum(w["count"] for w in lines)
    out = sorted((weighed(w, a.likely_tests) for w in lines), key=lambda w: -w["count"])
    for w in per_day(out, days or 1.0):
        print(json.dumps(w))
    refused = sum(n for why, n in skipped.items() if why.startswith("refused"))
    print(f"{len(lines)} distinct queries ({total} runs over {days or 0:g} days"
          + (", from --days" if a.days else ", from the timestamps") + f") on {a.package}"
          + f"; {refused} refused"
          + "".join(f"; left out {n}: {why}" for why, n in sorted(skipped.items())), file=sys.stderr)
    tests = [w for w in lines if w.get("group") == LIKELY_TEST]
    if tests:
        why = "; ".join(sorted({w["why_test"] for w in tests}))
        print(f"{len(tests)} of the queries look like a scheduled test ({why}): {sum(w['count'] for w in tests)} of the "
              f"{total} runs, {sum(w['count'] / (w.get('sessions') or 1) for w in tests):g} counted as one session each. "
              + ("Every run is weighed. To weigh each as one session: --likely-tests once" if a.likely_tests == "count"
                 else "Each is weighed as one session (--likely-tests once); `runs` keeps every run"), file=sys.stderr)
    if givens:
        print(f"--given {', '.join(givens)} was given to {given_to} of {len(lines)} lines, which had no givens; "
              f"their times are for that caller", file=sys.stderr)
    if not lines and skipped.get("no request body (the log is not at debug level)"):
        print("Fix: restart Publisher with PUBLISHER_LOGGING_LEVEL=debug for the capture window",
              file=sys.stderr)
    if skipped.get("ad-hoc query text is not in the logs store"):
        print("To replay the ad-hoc queries too: run Publisher with PUBLISHER_LOGGING_LEVEL=debug "
              "for the capture window and read its log with --publisher-log", file=sys.stderr)
    return 0 if lines else 1


if __name__ == "__main__":
    sys.exit(main())
