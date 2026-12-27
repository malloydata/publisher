#!/usr/bin/env python3
"""What a person sets per analytical domain, and whether an option meets it.
Stdlib only; read by simulate.py.

A domain is a published entry point: a source a package's `index.malloy`
exposes (docs/discovery-and-access.md). A replayed query belongs to the
domain its path report names as its source (`shape.sourceName`).

Each domain has two targets, and nothing is set per query:

- `freshness_hours` (24 by default): how old the data its stored tables
  serve may be. Each stored table refreshes often enough to meet the
  freshness of the domain it serves (refreshes_per_day).
- `tail_ms` (1000 by default), checked two ways. The slowest 5% of the
  domain's runs (its p95, each query counted as often as it runs) must be
  under it. And every report tile of the domain must be under it, judged on
  its slowest repeat (`max_ms`), as must each report's load time
  (report_load_ms).

They live in the set's eval.toml:

    [performance]
    serving = "lake"            # or "warehouse", or "either": where stored tables may live
    freshness_hours = 24        # every domain, unless it says otherwise
    tail_ms = 1000

    [performance.domain.orders]
    freshness_hours = 1
    tail_ms = 800

How often a query runs is never set here: it is read from the workload.

A report's tiles load together, so a report waits on its slowest tile
under contention. Tiles share parallel slots where they run: `lake_slots`
(4: a managed-lake worker runs 4 DuckDB threads) for a tile a stored table in
the lake answers, `warehouse_slots` for one the warehouse runs. N tiles on P
slots load in ceil(N/P) waves, each as long as its slowest tile. On a
package's own DuckDB (`warehouse_serial`, set when every connection the model
reads is DuckDB) queries run one at a time on one session, so a page's
warehouse tiles add up. That is an estimate, and every report says so.

A query's page is its `report` (or its `modelPath` when that is a report);
where it has none, each surface that asks it (a workload line's `surface`, a
replay's `surfaces`) is its page, named `<surface> (surface)`.
"""
from __future__ import annotations

import math
import pathlib
import re
import sys
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-answer" / "scripts"))
import config  # noqa: E402
import rules  # noqa: E402

DEFAULT_FRESHNESS_HOURS = 24.0
DEFAULT_TAIL_MS = 1000.0
SERVINGS = config.TABLE_STORAGE
# A managed-lake worker runs 4 DuckDB threads, so 4 tiles read its tables at once.
LAKE_SLOTS = 4
# How many tiles the warehouse runs at once for one report. Not measured: a
# placeholder until a replay of a report's tiles in parallel times it. Set
# `warehouse_slots` to your warehouse's concurrency.
WAREHOUSE_SLOTS = 8
DOMAIN_KEYS = ("freshness_hours", "tail_ms")
LOAD_BASIS = "estimate"
ARTIFACT = re.compile(r"^\s*##\|?\s*artifact\b", re.M)


def settings(get: Any) -> dict[str, Any]:
    """The targets from a `[performance]` reader (`get(key)`), every default
    filled in. `max_staleness_hours` is the older name of `freshness_hours`
    and is read when the new one is unset."""
    serving = get("serving") or "lake"
    if serving not in SERVINGS:
        raise SystemExit(f"Invalid eval.toml on 'performance.serving': expected one of "
                         f"{', '.join(SERVINGS)}, got {serving!r}. Fix: serving = \"lake\"")
    fresh = get("freshness_hours") or get("max_staleness_hours") or DEFAULT_FRESHNESS_HOURS
    return {"serving": serving, "freshness_hours": float(fresh),
            "tail_ms": float(get("tail_ms") or DEFAULT_TAIL_MS),
            "lake_slots": int(get("lake_slots") or LAKE_SLOTS),
            "warehouse_slots": int(get("warehouse_slots") or WAREHOUSE_SLOTS),
            "domain": {name: dict(v) for name, v in (get("domain") or {}).items()}}


def target(s: dict[str, Any], domain: str) -> tuple[float, float]:
    """(freshness_hours, tail_ms) for one domain: its own, else the package's."""
    own = (s.get("domain") or {}).get(domain) or {}
    return (float(own.get("freshness_hours") or s["freshness_hours"]),
            float(own.get("tail_ms") or s["tail_ms"]))


def refreshes_per_day(hours: float | None) -> float:
    """Builds a day that keep data within `hours`: whole builds under a
    day, a fraction above it (one a week is 1/7). simulate.score's rule."""
    if not hours:
        return 24.0
    return float(math.ceil(24 / hours)) if hours < 24 else 24 / hours


def domain_of(row: dict[str, Any]) -> str:
    """The domain a replayed query belongs to: the source it reads."""
    return (row.get("domain") or (row.get("shape") or {}).get("sourceName") or row.get("source")
            or "(unknown source)")


def report_paths(repo: pathlib.Path | None) -> set[str]:
    """Every report in the model package: a `.malloy` file with an
    `## artifact` tag, by its path from the package root."""
    if not repo or not pathlib.Path(repo).is_dir():
        return set()
    root = pathlib.Path(repo)
    out = set()
    for f in config.malloy_files(root):
        try:
            if ARTIFACT.search(f.read_text()):
                out.add(str(f.relative_to(root)))
        except OSError:
            continue
    return out


def report_of(row: dict[str, Any], reports: set[str]) -> str | None:
    """The report a query is a tile of: the workload line's `report`, else
    its `modelPath` when that path is a report. None for any other query."""
    if row.get("report"):
        return str(row["report"])
    path = row.get("modelPath")
    return path if path and path in reports else None


def runs_a_day(v: Any) -> float | int:
    """A runs-a-day count as given: a whole number stays one, and a fraction
    (0.4286 is three runs over a week, as workload_from_logs writes it) is
    kept, never cut to 0."""
    f = float(v or 0)
    return int(f) if f.is_integer() else f


def surfaces_of(row: dict[str, Any]) -> dict[str, float | int]:
    """The surfaces that ask this query and how many times a day each does:
    a replay's `surfaces` ({name: runs}), else a workload line's `surface`
    with its `count`. Empty when the workload names none."""
    if isinstance(row.get("surfaces"), dict) and row["surfaces"]:
        return {str(k): runs_a_day(v) for k, v in row["surfaces"].items()}
    if row.get("surface"):
        return {str(row["surface"]): runs_a_day(row.get("count") or 1)}
    return {}


def runs_text(n: float | int, width: int) -> str:
    """A runs-a-day count for a report column: whole numbers as they are, a
    fraction to two places."""
    return f"{n:{width},.0f}" if float(n).is_integer() else f"{n:{width}.2f}"


def reports_of(row: dict[str, Any], reports: set[str]) -> list[str]:
    """The pages a query loads on, for the tile and load checks: its report
    (report_of) when it has one, else each surface that asks it, named
    `<surface> (surface)`. A workload line carries `surface` and no `report`,
    so without this the tile and load checks saw no page at all."""
    rep = report_of(row, reports)
    if rep:
        return [rep]
    return [f"{name} (surface)" for name in sorted(surfaces_of(row))]


def waves_ms(tiles: list[float], slots: int) -> float:
    """N tiles on `slots` parallel slots: ceil(N/slots) waves, slowest
    first, each as long as its slowest tile."""
    xs = sorted(tiles, reverse=True)
    slots = max(1, slots)
    return sum(xs[i] for i in range(0, len(xs), slots))


def load_ms(tiles: list[tuple[float, str]], s: dict[str, Any]) -> float:
    """A report's load time, an estimate: its tiles in the lake and in the
    warehouse each load in waves on their own slots, side by side. On a
    package's own DuckDB (`warehouse_serial`) the warehouse's tiles run one
    after another on its one session, so they add up."""
    lake = [ms for ms, where in tiles if where == "lake"]
    wh = [ms for ms, where in tiles if where != "lake"]
    wh_ms = sum(wh) if s.get("warehouse_serial") else waves_ms(wh, s.get("warehouse_slots") or WAREHOUSE_SLOTS)
    return max(waves_ms(lake, s.get("lake_slots") or LAKE_SLOTS), wh_ms)


def load_basis(s: dict[str, Any]) -> str:
    """How load_ms added the warehouse's tiles up, for the report."""
    return ("serial: the package's own DuckDB runs one query at a time, so tiles add up"
            if s.get("warehouse_serial") else
            f"parallel: {s.get('warehouse_slots') or WAREHOUSE_SLOTS} warehouse slots, "
            f"{s.get('lake_slots') or LAKE_SLOTS} lake slots, in waves")


def span(ms: float | None) -> str:
    if ms is None:
        return "unknown"
    return f"{ms:g} ms" if ms < 1000 else f"{ms / 1000:.3g} s"


def check(rows: list[dict[str, Any]], preds: list[dict[str, Any]], builds: list[dict[str, Any]],
          s: dict[str, Any], reports: set[str]) -> list[dict[str, Any]]:
    """One result per domain for one option: its targets, what the option
    delivers, and whether it meets them.

    `rows`: the replay's queries. `preds`: the option's forecast per query
    (simulate.score's predictions: `qid`, `count`, `predicted_ms`,
    `method`, `ran_on`). `builds`: its stored tables, each with `source` and
    `per_day`. A query measured live in this replay (unchanged) is judged on
    its slowest repeat, `max_ms`; a table a replay timed, or a forecast, has
    one number, its predicted time."""
    by_qid = {str(r["qid"]): r for r in rows}
    out: dict[str, dict[str, Any]] = {}
    tiles: dict[str, list[tuple[str, float, str]]] = {}
    for p in preds:
        r = by_qid.get(str(p["qid"])) or {}
        d = domain_of(r) if r else (p.get("source") or "(unknown source)")
        x = out.setdefault(d, {"domain": d, "pairs": [], "queries": 0, "forecast": 0, "tiles": []})
        count = p.get("count") or 1
        x["pairs"].append((p["predicted_ms"], count))
        x["queries"] += 1
        measured = str(p.get("method") or "").startswith("measured")
        x["forecast"] += 0 if measured else 1
        # The replay's own slowest repeat is this query's only when that replay
        # is what the forecast measured: not a table timed in another replay.
        own = measured and not p.get("covered")
        for rep in reports_of(r, reports):
            slow = max(p["predicted_ms"], r.get("max_ms") or 0) if own else p["predicted_ms"]
            where = "lake" if p.get("ran_on") == rules.LAKE else "warehouse"
            x["tiles"].append((str(p["qid"]), slow, rep))
            tiles.setdefault(rep, []).append((str(p["qid"]), slow, where))
    loads = {rep: load_ms([(ms, w) for _, ms, w in ts], s) for rep, ts in tiles.items()}
    results = []
    for d, x in sorted(out.items()):
        fresh, tail = target(s, d)
        mine = [b for b in builds if b.get("source") == d]
        per_day = max((b.get("per_day") or 0 for b in mine), default=0)
        stale = round(24 / per_day, 2) if per_day else None
        p95 = _p95(x["pairs"])
        slowest = max(x["tiles"], key=lambda t: t[1], default=None)
        reps = sorted({rep for _, _, rep in x["tiles"]})
        worst = max(reps, key=lambda rep: loads[rep], default=None)
        why = []
        if p95 is not None and p95 > tail:
            why.append(f"domain {d}: its slowest 5% of runs take {span(p95)} (p95), over tail_ms {span(tail)}")
        if slowest and slowest[1] > tail:
            why.append(f"domain {d}: tile {slowest[0]} of report {slowest[2]} takes {span(slowest[1])} at its "
                       f"slowest, over tail_ms {span(tail)}")
        # A report waits at least as long as its slowest tile, so its load
        # is named only when every tile is under the target on its own: the
        # miss is then the tiles' contention.
        if worst and loads[worst] > tail and not (slowest and slowest[1] > tail):
            n = len(tiles[worst])
            why.append(f"domain {d}: report {worst} loads in about {span(loads[worst])} ({n} tiles loading "
                       f"together; an estimate), over tail_ms {span(tail)}")
        if stale is not None and stale > fresh + 1e-9:
            why.append(f"domain {d}: its tables refresh every {stale:g} h, over freshness_hours {fresh:g}")
        results.append({
            "domain": d, "freshness_hours": fresh, "tail_ms": tail,
            "staleness_hours": stale, "refreshes_per_day": per_day or None,
            "p95_ms": p95, "p95_basis": "forecast" if x["forecast"] else "measured",
            "queries": x["queries"], "runs_per_day": sum(c for _, c in x["pairs"]),
            "slowest_tile": slowest[0] if slowest else None,
            "slowest_tile_ms": slowest[1] if slowest else None,
            "slowest_report": worst, "report_load_ms": round(loads[worst], 1) if worst else None,
            "report_tiles": len(tiles[worst]) if worst else None,
            "report_load_basis": LOAD_BASIS if worst else None,
            "meets": not why, "why_not": "; ".join(why) or None})
    return results


def _p95(pairs: list[tuple[float, int]]) -> float | None:
    """The weighted p95: Measure's rule (boxes/measure_rules.weighted_percentile)."""
    from boxes.measure_rules import weighted_percentile
    return weighted_percentile(pairs, 0.95)


def misses(results: list[dict[str, Any]]) -> list[str]:
    """Every target an option misses, in words, domain by domain."""
    return [r["why_not"] for r in results if r.get("why_not")]


def miss_key(results: list[dict[str, Any]], usd: float | None) -> tuple[int, float, float]:
    """How far an option is from meeting every target, for picking the
    closest when none meets them: how many domains miss, then by how much
    (each overshoot as a share of its target, summed), then the cost."""
    over = 0.0
    for r in results:
        tail = r["tail_ms"]
        for v in (r["p95_ms"], r["slowest_tile_ms"], r["report_load_ms"]):
            if v is not None and v > tail:
                over += v / tail - 1
        if r["staleness_hours"] and r["staleness_hours"] > r["freshness_hours"]:
            over += r["staleness_hours"] / r["freshness_hours"] - 1
    return (sum(1 for r in results if not r["meets"]), round(over, 6),
            math.inf if usd is None else usd)
