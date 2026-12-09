#!/usr/bin/env python3
"""Turn query logs into a workload file a query replay can time. Stdlib only.

  python3 workload_from_logs.py --package storefront --publisher-log server.log > workload.jsonl
  python3 workload_from_logs.py --package storefront --rows executions.jsonl > workload.jsonl
  python3 eval.py query-replay --set <set-dir> --queries workload.jsonl --label perf-01

Step 2 of the optimization loop (reference/optimization-loop.md), for speed:
the queries people actually ran, each with how often it ran, in the format
`query-replay --queries` reads (one JSON object per line: `query`, `count`,
`modelPath`, `givens`, and `surface` when the rows name one).

Two inputs:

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
  lines, so a replay can split its time by surface).

A query that names givens without their values cannot be replayed as it ran:
it is left out and counted, never guessed. A refused query (access denied, a
source not queryable: 403 or 404, or an `outcome` of `denied_*` or
`refused_*`) and a failed one (any other status not 2xx) are left out and
counted apart. Identical queries (same text, model and givens) are one line.

`count` is runs a day, which is how `simulate` reads it: the runs in the
window divided by the window's days. The window is `--days`, else the span of
the input's timestamps (`at` or `timestamp`), at least one day. Input with no
timestamps and no `--days` is refused: a count over an unknown window cannot
be made a rate. A summary goes to stderr.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # the agent computer mounts this package read-only

import argparse
import datetime as dt
import json
import re
import sys
import urllib.parse
from typing import Any, Iterable

ANSI = re.compile(r"\x1b\[[0-9;]*m")
QUERY_LINE = re.compile(
    r"POST /api/v0/environments/(?P<env>[^/\s]+)/packages/(?P<pkg>[^/\s]+)"
    r"/models/(?P<model>[^\s?]+?)/query(?:\?\S*)?\s+(?P<json>\{.*\})\s*$")


DAY_S = 86_400.0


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
    return [{**w, "count": round(w["count"] / days, 4)} for w in lines]


def query_text(payload: dict[str, Any]) -> str | None:
    """The Malloy to replay: ad-hoc text as sent, a named query or view rebuilt."""
    if isinstance(payload.get("query"), str) and payload["query"].strip():
        return payload["query"]
    name = payload.get("queryName")
    if not isinstance(name, str) or not name:
        return None
    src = payload.get("sourceName")
    return f"run: {src} -> {name}" if isinstance(src, str) and src else f"run: {name}"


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
        payload = rec.get("payload")
        if not isinstance(payload, dict):
            yield {"skip": "no request body (the log is not at debug level)"}
            continue
        why = refusal(int(rec.get("statusCode") or 0), rec.get("outcome"))
        if why:
            yield {"skip": why}
            continue
        yield {"query": query_text(payload), "modelPath": urllib.parse.unquote(m["model"]),
               "givens": payload.get("givens") or None, "count": 1, "environment": env,
               "at": stamp(rec.get("timestamp"))}


def from_rows(lines: Iterable[str], package: str,
              environment: str | None = None) -> Iterable[dict[str, Any]]:
    for raw in lines:
        if not raw.strip():
            continue
        r = json.loads(raw)
        if r.get("package") != package:
            continue
        if environment is not None and r.get("environment") not in (None, environment):
            continue
        status = r.get("status")
        why = refusal(int(status) if str(status or "").isdigit() else None,
                      r.get("outcome") or (status if isinstance(status, str) and not status.isdigit() else None))
        if why:
            yield {"skip": why}
            continue
        if r.get("givenKeys") and not r.get("givens"):
            yield {"skip": "names givens without their values"}
            continue
        yield {"query": query_text(r), "modelPath": r.get("modelPath"),
               "givens": r.get("givens") or None, "count": int(r.get("count") or 1),
               "surface": r.get("surface") or None, "environment": r.get("environment") or None,
               "at": stamp(r.get("at") or r.get("timestamp"))}


def workload(items: Iterable[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """(one line per distinct query with its count, most frequent first;
    how many of each kind were left out)."""
    merged: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    skipped: dict[str, int] = {}
    for it in items:
        if "skip" in it:
            skipped[it["skip"]] = skipped.get(it["skip"], 0) + 1
            continue
        if not it.get("query") or not it.get("modelPath"):
            skipped["no query text or model path"] = skipped.get("no query text or model path", 0) + 1
            continue
        key = (it["query"], it["modelPath"], json.dumps(it.get("givens"), sort_keys=True),
               it.get("surface") or "", it.get("environment") or "")
        if key in merged:
            merged[key]["count"] += it["count"]
        else:
            # The environment keeps two packages of one name apart; it is not
            # a field the replay reads.
            merged[key] = {k: v for k, v in it.items()
                           if v is not None and k not in ("environment", "at")}
    out = sorted(merged.values(), key=lambda w: (-w["count"], w["query"]))
    return out, skipped


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--package", required=True, help="the package whose queries to keep")
    ap.add_argument("--environment", default=None,
                    help="the environment whose package that is. Required when the logs hold "
                         "a package of that name in more than one environment")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--publisher-log", help="a Publisher server log at debug level")
    src.add_argument("--rows", help="a JSONL file of executed queries")
    ap.add_argument("--days", type=float, default=None,
                    help="the window the input covers, in days; `count` is runs over it a day. "
                         "Default: the span of the input's timestamps, at least one day")
    a = ap.parse_args(argv)
    if a.days is not None and not a.days > 0:
        print(f"Invalid --days: expected a number of days above 0, got {a.days:g}. Fix: --days 7",
              file=sys.stderr)
        return 2
    path = a.publisher_log or a.rows
    with open(path, encoding="utf-8", errors="replace") as f:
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
    lines, skipped = workload(items)
    days = a.days or window_days(it for it in items if "skip" not in it)
    if lines and days is None:
        print("Invalid input: no query carries a timestamp, so the window it covers is unknown and "
              "its counts cannot be made runs a day. Fix: pass --days <the window in days>",
              file=sys.stderr)
        return 2
    total = sum(w["count"] for w in lines)
    for w in per_day(lines, days or 1.0):
        print(json.dumps(w))
    refused = sum(n for why, n in skipped.items() if why.startswith("refused"))
    print(f"{len(lines)} distinct queries ({total} runs over {days or 0:g} days"
          + (", from --days" if a.days else ", from the timestamps") + f") on {a.package}"
          + f"; {refused} refused"
          + "".join(f"; left out {n}: {why}" for why, n in sorted(skipped.items())), file=sys.stderr)
    if not lines and skipped.get("no request body (the log is not at debug level)"):
        print("Fix: restart Publisher with PUBLISHER_LOGGING_LEVEL=debug for the capture window",
              file=sys.stderr)
    return 0 if lines else 1


if __name__ == "__main__":
    sys.exit(main())
