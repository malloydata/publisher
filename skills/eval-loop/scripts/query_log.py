#!/usr/bin/env python3
"""Read Publisher's query log into a workload-shaped file: each query that was run, with what it read. Stdlib only.

  python3 query_log.py --log server.log [--package storefront] > queries.jsonl

Collect's reader of live traffic (reference/framework.md, B1): Publisher
writes one access record per query, at info, on the REST route and the MCP
`execute_query` tool alike (docs/access-record.md). Each is read with the one
reader Measure uses for an answer's queries (boxes/measure_rules.query_record),
so a live query and an eval query are recorded the same way: the source it
entered, the view, the join path, every field it read, whether it failed and
its error.

Out: one JSON object per line, one per distinct query shape (the record's
`shape.key`, else its source and fields), in first-seen order, with `count`
(how many times it ran), `failed` (how many of those failed), the first
error, `environment`, `package`, `modelPath`, and the first and last time it
ran. An access record never holds the query text, so these lines are not a
replay workload (workload_from_logs.py builds that). No sampling: every
record in the log is read.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any, Iterable

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from boxes import measure_rules  # noqa: E402

# The message Publisher logs each access record under (access_record.ts, writeAccessRecord).
MESSAGE = "Access record"


# A terminal colour code, which the console log writes around its level.
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def access_records(lines: Iterable[str]) -> list[dict[str, Any]]:
    """Every access record in a server log, in either form Publisher writes: the console line
    (`info: Access record {...}`, the record's JSON after the message) or a JSON line whose message is
    MESSAGE, its fields at the top level or under `meta`. Any other line is skipped."""
    out = []
    for line in lines:
        line = ANSI.sub("", line).strip()
        if line.startswith("{"):
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if isinstance(r, dict) and (r.get("message") or r.get("msg")) == MESSAGE:
                out.append(r["meta"] if isinstance(r.get("meta"), dict) else r)
            continue
        at = line.find(MESSAGE + " {")
        if at < 0:
            continue
        try:
            r = json.loads(line[at + len(MESSAGE) + 1:])
        except ValueError:
            continue
        if isinstance(r, dict):
            out.append(r)
    return out


def query_lines(records: Iterable[dict[str, Any]], package: str | None = None) -> list[dict[str, Any]]:
    """One line per distinct query shape, with its counts (see the module doc)."""
    by: dict[str, dict[str, Any]] = {}
    for r in records:
        if package and r.get("package") != package:
            continue
        failed = r.get("outcome") not in (None, "ok")
        rec = measure_rules.query_record(r, model_path=r.get("modelPath"),
                                         error=(r.get("error") or r.get("errorCode") or r.get("outcome"))
                                         if failed else None)
        shape = r.get("shape") if isinstance(r.get("shape"), dict) else {}
        key = shape.get("key") or json.dumps([rec["source"], rec["fields"]])
        at = r.get("timestamp") or r.get("at")
        line = by.setdefault(key, {"key": key, "environment": r.get("environment"), "package": r.get("package"),
                                   "modelPath": r.get("modelPath"), **{k: rec[k] for k in (
                                       "source", "view", "joins", "fields", "grouped", "filtered", "measures",
                                       "known")},
                                   "count": 0, "failed": 0, "error": None, "first_at": at, "last_at": at})
        line["count"] += 1
        line["failed"] += failed
        line["error"] = line["error"] or rec["error"]
        line["last_at"] = at or line["last_at"]
    return list(by.values())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--log", required=True, type=pathlib.Path, help="a Publisher server log")
    ap.add_argument("--package", default=None, help="only this package's queries")
    a = ap.parse_args(argv)
    recs = access_records(a.log.read_text(errors="replace").splitlines())
    lines = query_lines(recs, a.package)
    for line in lines:
        print(json.dumps(line, sort_keys=True))
    print(f"# {len(recs)} access record(s), {len(lines)} distinct query shape(s)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
