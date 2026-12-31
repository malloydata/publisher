#!/usr/bin/env python3
"""The `host_build` and `host_build_unit` rows of a replay: the builds a
hosted package ran (its stored tables and its dimension indexes), read from
`host_builds.json` in the replay's folder. Stdlib only. record.py writes them
beside the replay's `timing` rows.

A hosted replay does not see the host's builds: the query API says which table
answered a query, never that a build was running beside it. Your host's setup
says how to list a package's build runs; save that list, as JSON, to
`<run>/host_builds.json` after the replay. Lines before the JSON (a CLI's
banner) are skipped. Each run is an object with these fields, all optional
but `id`:

  id, buildNumber, trigger, status, triggeringVersionId, startedAt,
  completedAt, failureReason, error, partialFailure,
  buildPlan: builtSources, reusedSources, unsupportedSources (lists of
    names), failedSources ({name: reason}), refusedSources (list of
    {name, reason, message}), builtDimensions, reusedDimensions (lists),
    failedDimensions ({name: reason}), skippedDimensions ({name: reason or
    {reason, message}})

  host_build       one row per build run: its status, version, times, and how
                   many sources and indexes it built, reused, failed, refused
                   or skipped. `overlaps_replay`: it was running at some point
                   while the replay ran, so it may have slowed the replay.
  host_build_unit  one row per source or index a run named, with what happened
                   to it and why. A run that lists none (a reused-only run, or
                   a listing that left the plan out) has none.

A missing or unreadable file gives no rows: the builds are unknown, not none.
"""
from __future__ import annotations

import datetime
import json
import pathlib
import sys
from typing import Any

FILE = "host_builds.json"
UNIT_KINDS = ("source", "index")
OUTCOMES = ("built", "reused", "failed", "refused", "skipped", "unsupported")


def parse(text: str) -> list[dict[str, Any]]:
    """The build runs in `text`: a JSON list, or an object with a `runs` or
    `items` list, after any lines before it. [] when the text holds no JSON.

    The JSON starts at the first line that begins with `[` or `{` and parses;
    a banner line that merely contains a bracket is skipped. Text that has
    such a line but none of them parses raises ValueError, never [] read as
    "no builds"."""
    dec = json.JSONDecoder()
    starts, at = [], 0
    for line in text.splitlines(keepends=True):
        lead = len(line) - len(line.lstrip())
        if line.lstrip()[:1] in ("[", "{"):
            starts.append(at + lead)
        at += len(line)
    got: Any = None
    for i in starts:
        try:
            got = dec.raw_decode(text, i)[0]
            break
        except ValueError:
            continue
    else:
        if starts:
            raise ValueError("the host's output has a line that starts like JSON, and none of them "
                             "parses as a list of build runs")
        return []
    if isinstance(got, dict):
        got = got.get("runs") or got.get("items") or []
    return [r for r in got if isinstance(r, dict) and r.get("id")] if isinstance(got, list) else []


def when(v: Any) -> datetime.datetime | None:
    if not isinstance(v, str) or not v:
        return None
    try:
        t = datetime.datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def reason(v: Any) -> str | None:
    if isinstance(v, dict):
        return v.get("reason") or v.get("message")
    return str(v) if v not in (None, "") else None


def units(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """Each source and index the plan names, with its outcome and reason."""
    out = []
    def add(kind, outcome, names):
        if isinstance(names, dict):
            for n, why in names.items():
                out.append({"unit_kind": kind, "name": str(n), "outcome": outcome, "reason": reason(why),
                            "message": why.get("message") if isinstance(why, dict) else
                            (why if isinstance(why, str) else None)})
        for n in names if isinstance(names, list) else []:
            if isinstance(n, dict):
                out.append({"unit_kind": kind, "name": str(n.get("name")), "outcome": outcome,
                            "reason": n.get("reason"), "message": n.get("message")})
            else:
                out.append({"unit_kind": kind, "name": str(n), "outcome": outcome, "reason": None, "message": None})
    for outcome, key in (("built", "builtSources"), ("reused", "reusedSources"), ("failed", "failedSources"),
                         ("refused", "refusedSources"), ("unsupported", "unsupportedSources")):
        add("source", outcome, plan.get(key))
    for outcome, key in (("built", "builtDimensions"), ("reused", "reusedDimensions"),
                         ("failed", "failedDimensions"), ("skipped", "skippedDimensions")):
        add("index", outcome, plan.get(key))
    return out


def reported(plan: dict[str, Any], us: list[dict[str, Any]], kind: str) -> bool:
    """Whether the plan reports this kind: it counts them, or names one."""
    total = plan.get("sourceCount" if kind == "source" else "dimensionCount")
    return total is not None or any(u["unit_kind"] == kind for u in us)


def rows(runs: list[dict[str, Any]], replay_start: Any, replay_end: Any) -> tuple[list[dict], list[dict]]:
    """The host_build and host_build_unit rows (no replay columns)."""
    r0, r1 = when(replay_start), when(replay_end)
    builds, all_units = [], []
    for r in runs:
        bid = str(r["id"])
        s, e = when(r.get("startedAt")), when(r.get("completedAt"))
        plan = r.get("buildPlan") if isinstance(r.get("buildPlan"), dict) else {}
        us = units(plan)
        count = lambda kind, outcome: sum(1 for u in us if u["unit_kind"] == kind and u["outcome"] == outcome)  # noqa: E731
        # Running at some point inside the replay. A run with no end was still running when listed.
        overlaps = (None if not (s and r0 and r1) else s <= r1 and (e is None or e >= r0))
        builds.append({
            "build_id": bid, "build_number": r.get("buildNumber"), "trigger": r.get("trigger"),
            "status": r.get("status"), "version": r.get("triggeringVersionId"),
            "started_at": r.get("startedAt"), "ended_at": r.get("completedAt"),
            "build_ms": round((e - s).total_seconds() * 1000) if s and e else None,
            "overlaps_replay": overlaps, "partial_failure": r.get("partialFailure"),
            "error": r.get("failureReason") or r.get("error") or None,
            "has_plan": bool(us),
            # A kind the plan does not report (no count and no names) is unknown, not zero.
            **{f"{col}_{o}": count(kind, o) if reported(plan, us, kind) else None for col, kind, outs in
               (("sources", "source", ("built", "reused", "failed", "refused")),
                ("indexes", "index", ("built", "reused", "failed", "skipped"))) for o in outs}})
        all_units += [{"build_id": bid, **u} for u in us]
    return builds, all_units


def run_rows(run: pathlib.Path, started: Any, ended: Any) -> tuple[list[dict], list[dict]]:
    """A replay folder's rows, from its host_builds.json, against the replay's
    start and end."""
    try:
        runs = parse((run / FILE).read_text())
    except (OSError, UnicodeDecodeError):
        return [], []
    except ValueError as e:
        print(f"! {run / FILE}: {e}. Its builds are not recorded. Fix: save the host's JSON output "
              f"to that file again", file=sys.stderr)
        return [], []
    return rows(runs, started, ended)
