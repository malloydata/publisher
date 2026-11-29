#!/usr/bin/env python3
"""Predict what a table would do for the workload, before building it. Stdlib only.

  python3 eval.py simulate --set <set-dir> --from perf-01                    # options from the replay
  python3 eval.py simulate --set <set-dir> --from perf-01 --candidate <dir>  # one edited package, dry-run
  python3 eval.py simulate --set <set-dir> --check sim-01 --against perf-02  # prediction vs measurement

Step 4 of the optimization loop (reference/optimization-loop.md), for speed.
It reads a query replay (`--from`), whose results hold each query's time, how
often it ran, what answered it and its shape (the path report's grouped-by,
filtered-by and measures), and the speed objective in eval.toml's
[performance] section.

**Options from the replay** (no `--candidate`). For each source, it proposes
`#(rollup)` grains: the grain of each query still answered live, and the union
of them. A rollup at grain G holding measures M answers a query on the same
source when every field the query groups or filters by is in G and every
measure it uses is in M. That is the router's rule, so which queries a table
answers is close to exact; the router may still refuse a measure that cannot
be merged (a distinct count, an average), which only a dry run or a build
shows. The time of a query a table answers is not known before a build:
`table_read_ms` stands in for it. A build is assumed to take about as long as
the slowest live query on the same source, to read the whole source for a
stored copy (`source_bytes`) or about the largest query for a rollup, and to
run often enough to keep the data within `max_staleness_hours` (hourly when
unset). Every assumption is written into the output.

The option `fastest` is the set of tables with the lowest objective that meets
every limit; cost (`max_usd_per_day`) is a limit, and breaks ties.

**A candidate** (`--candidate <package-dir>`): the edited package is published
as a dry run (`POST …/packages?dryRun=true`), which builds nothing. Its build
plan names each table's grain and measures, and its serve verdicts say
whether each would serve. A table whose verdict is `live` answers nothing.

**A check** (`--check <sim-label> --against <replay>`): step 7. Each predicted
query is compared with what the replay measured: which table answered it, and
its time. The gaps are what to correct: `table_read_ms`, the build estimate,
or the coverage rule.

Writes `<workdir>/simulations/<label>/`: `options.json` (the options, every
prediction and the assumptions), `options.csv` and `predictions.csv` (for the
options app), and prints the options against the objective.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import pathlib
import shutil
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import ledger  # noqa: E402

OBJECTIVES = ("weighted_ms", "p95_ms")
MAX_GRAIN = 6
OPTION_COLUMNS = ["option", "kind", "source", "grain", "measures", "tier", "covered",
                  "objective_before", "objective_after", "saved_ms_per_day", "build_ms",
                  "refreshes_per_day", "build_ms_per_day", "net_ms_per_day", "staleness_hours",
                  "usd_per_day", "warehouse_usd_per_day", "credible_usd_per_day",
                  "warehouse_ms_per_day", "warehouse_bytes_per_day", "build_bytes",
                  "build_usd_per_day", "storage_usd_per_day", "feasible", "why_not",
                  "how_found"]
PREDICTION_COLUMNS = ["option", "qid", "source", "count", "bytes", "before_ms", "predicted_ms",
                      "covered", "why_not"]


# ------------------------------------------------------------------ inputs

def read_replay(run: pathlib.Path) -> list[dict[str, Any]]:
    """The replay's timed queries, errors left out."""
    path = run / "results.jsonl"
    if not path.is_file():
        raise SystemExit(f"{run} has no results.jsonl: --from must name a query replay. "
                         f"Fix: eval.py query-replay --set <set-dir> --label perf-01")
    return [r for r in ledger.read_jsonl(path) if not r.get("error") and r.get("median_ms") is not None]


def objective(cfg: Any) -> dict[str, Any]:
    """The speed objective from [performance], with every default said."""
    get = lambda k: cfg.get("performance", k)  # noqa: E731
    obj = get("objective")
    if obj not in OBJECTIVES:
        raise SystemExit(f"Invalid eval.toml on 'performance.objective': expected one of "
                         f"{', '.join(OBJECTIVES)}, got {obj!r}. Fix: objective = \"weighted_ms\"")
    return {"objective": obj,
            "max_staleness_hours": get("max_staleness_hours"),
            "max_build_ms_per_day": get("max_build_ms_per_day"),
            "max_usd_per_day": get("max_usd_per_day"),
            "usd_per_compute_hour": get("usd_per_compute_hour"),
            "usd_per_tb_scanned": get("usd_per_tb_scanned"),
            "credible_usd_per_compute_hour": get("credible_usd_per_compute_hour"),
            "credible_usd_per_gb_month": get("credible_usd_per_gb_month"),
            "usd_per_gb_month": get("usd_per_gb_month"),
            "source_bytes": get("source_bytes") or {},
            "table_read_ms": get("table_read_ms"),
            "table_storage": config.table_storage(cfg),
            "max_query_ms": get("max_query_ms")}


# ------------------------------------------------------------------ measures

import re  # noqa: E402

MEASURE = re.compile(r"\bmeasure:\s*(.*?)(?=\n\s*(?:#|dimension:|measure:|view:|join_\w+:|"
                     r"primary_key:|where:|rename:|except:|accept:|\}|$))", re.S)
NOT_MERGEABLE = (
    (re.compile(r"\bcount\s*\(\s*[^)\s]"), "a distinct count (count(x))"),
    (re.compile(r"\.avg\s*\(|\bavg\s*\("), "an average"),
    (re.compile(r"\b(percentile|median|stddev|variance|string_agg|count_distinct|"
                r"approx_\w+)\s*\(", re.I), "an aggregate that cannot be added up"),
)


def measure_kinds(repo: pathlib.Path | None) -> dict[str, str | None]:
    """Each measure the package declares, by name: None when a rollup can store
    it, or why it cannot. A rollup keeps rows at its grain and adds them up at
    query time, so it can hold a sum, a count(), a min, a max, a filtered one
    of those, and arithmetic over them, and nothing else: a distinct count or an
    average of rows at a finer grain cannot be rebuilt from the rows' totals.
    Read from the .malloy files, so it is an estimate: the dry run and the
    build are the router's own answer. Empty when there is no repo to read."""
    if not repo or not repo.is_dir():
        return {}
    text = "\n".join(f.read_text() for f in sorted(repo.rglob("*.malloy")))
    # Measures are keyed by name, not by source, so two sources may define one
    # name differently (a distinct count on the raw table, count() on a
    # table one row per thing counted). Every definition is kept, and the name
    # reads as one a rollup cannot hold if any of them cannot be added up.
    defs: dict[str, str] = {}
    for m in MEASURE.finditer(text):
        for part in re.split(r",\s*\n", m.group(1)):
            name, _, expr = part.partition(" is ")
            if expr:
                n = name.strip()
                defs[n] = f"{defs[n]}\n{expr.strip()}" if n in defs else expr.strip()
    kinds: dict[str, str | None] = {}

    def kind(name: str, seen: frozenset[str] = frozenset()) -> str | None:
        if name in kinds:
            return kinds[name]
        expr = defs.get(name, "")
        why = next((w for rx, w in NOT_MERGEABLE if rx.search(expr)), None)
        if why is None:
            for other in re.findall(r"[A-Za-z_]\w*", expr):
                if other in defs and other != name and other not in seen:
                    inner = kind(other, seen | {name})
                    if inner:
                        why = f"built from {other}, {inner.split(', ')[0] if ', built' in inner else inner}"
                        break
        kinds[name] = why
        return why

    for n in defs:
        kind(n)
    return kinds


def unmergeable(shape: dict[str, Any] | None, kinds: dict[str, str | None]) -> list[str]:
    """The query's measures a rollup cannot store, each with why."""
    out = []
    for m in (shape or {}).get("measures") or []:
        why = kinds.get(m.split(".")[-1]) if "." not in m else None
        if why:
            out.append(f"{m} is {why}")
    return out


# ------------------------------------------------------------------ coverage

def dims(shape: dict[str, Any] | None) -> set[str]:
    return set((shape or {}).get("groupedBy") or []) | set((shape or {}).get("filteredBy") or [])


def covers(table: dict[str, Any], row: dict[str, Any]) -> tuple[bool, str | None]:
    """Would `table` answer this query? (yes, why not). The router's rule for a
    rollup: same source, grain holds every grouped and filtered field, every
    measure is stored, and every measure can be added up (`NOT_MERGEABLE`
    otherwise, read from the model by measure_kinds). A materialized source
    answers any query on it."""
    shape = row.get("shape")
    if table["kind"] == "rollup" and row.get("unmergeable"):
        return False, "NOT_MERGEABLE: " + "; ".join(row["unmergeable"])
    if not shape:
        return False, "no path report for this query, so its shape is unknown"
    if shape.get("sourceName") != table["source"]:
        return False, "another source"
    if table["kind"] == "materialized":
        return True, None
    missing = sorted(dims(shape) - set(table["grain"]))
    if missing:
        return False, f"GRAIN_TOO_COARSE: the grain lacks {', '.join(missing)}"
    absent = sorted(set(shape.get("measures") or []) - set(table["measures"]))
    if absent:
        return False, f"MISSING_FIELD: the table does not store {', '.join(absent)}"
    return True, None


def proposed_tables(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rollup grains worth trying, from the queries still answered live: each
    query's own grain, and per source the union of them while it stays small.
    Each table holds the measures of the queries its grain covers."""
    live = [r for r in rows if (r.get("served_by") or {}).get("kind") in ("live", None)
            and r.get("shape")]
    by_source: dict[str, list[dict[str, Any]]] = {}
    for r in live:
        by_source.setdefault(r["shape"]["sourceName"], []).append(r)
    out, seen = [], set()
    for src, rs in sorted(by_source.items()):
        grains = [sorted(dims(r["shape"])) for r in rs]
        union = sorted(set().union(*map(set, grains)))
        if len(union) <= MAX_GRAIN:
            grains.append(union)
        for g in grains:
            key = (src, tuple(g))
            if key in seen:
                continue
            seen.add(key)
            measures = sorted({m for r in rs if dims(r["shape"]) <= set(g)
                               and not r.get("unmergeable")
                               for m in r["shape"].get("measures") or []})
            if measures:
                out.append({"kind": "rollup", "source": src, "grain": g, "measures": measures,
                            "tier": "estimate"})
    return out


def local_server(base: str) -> bool:
    """Whether the Publisher at `base` runs on this machine, so it can read a
    directory here by its path."""
    host = urllib.parse.urlparse(base).hostname or ""
    return host in ("localhost", "127.0.0.1", "::1") or host.endswith(".localhost")


def dry_run_tables(base: str, environment: str, name: str,
                   location: pathlib.Path) -> tuple[list[dict[str, Any]], list[str]]:
    """The tables an edited package would build, from a dry-run publish: each
    with its grain, measures and serve verdict. Nothing is built. Returns
    (tables, the package's error warnings)."""
    url = f"{base.rstrip('/')}/api/v0/environments/{environment}/packages?dryRun=true"
    req = urllib.request.Request(url, data=json.dumps({"name": name, "location": str(location)}).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            d = json.loads(r.read())
    except urllib.error.HTTPError as e:
        # The package would not load: an annotation that cannot be honoured,
        # such as a rollup on a measure it cannot merge. Nothing would serve.
        body = e.read().decode()[:600]
        return [{"name": str(location.name), "kind": "refused", "source": "(package)",
                 "grain": [], "measures": [], "tier": "dry-run", "verdict": "refused",
                 "verdict_message": f"the package does not load (HTTP {e.code}): {body}"}], []
    verdicts = {v.get("sourceName"): v for v in d.get("serveVerdicts") or []}
    tables = []
    plan = d.get("buildPlan") or {}
    for s in (plan.get("sources") or {}).values():
        v = verdicts.get(s.get("name")) or {}
        t = {"name": s.get("name"), "tier": "dry-run", "verdict": v.get("verdict"),
             "verdict_message": v.get("message")}
        pre = s.get("preaggregate")
        if pre:
            t.update(kind="rollup", source=pre.get("baseSourceName"),
                     grain=list(pre.get("grainDimensions") or []),
                     measures=list(pre.get("measures") or []))
        else:
            t.update(kind="materialized", source=s.get("name"), grain=[], measures=[])
        tables.append(t)
    for name, why in (plan.get("refusedSources") or {}).items():
        said = (why.get("message") or why.get("reason") or json.dumps(why)) \
            if isinstance(why, dict) else str(why)
        reason = why.get("reason") if isinstance(why, dict) else None
        tables.append({"name": name, "kind": "refused", "source": str(name).split("@")[0],
                       "grain": [], "measures": [], "tier": "dry-run", "verdict": "refused",
                       "verdict_message": f"{str(name).split('@')[0]} is refused"
                                          + (f" ({reason})" if reason else "") + f": {said}"})
    errors = [w.get("message") for w in d.get("warnings") or [] if w.get("severity") == "error"]
    return tables, errors


# ------------------------------------------------------------------ prediction

def p95(values: list[tuple[float, int]]) -> float | None:
    """The 95th percentile of query times, each query counted as often as it ran."""
    xs = sorted(values)
    total = sum(c for _, c in xs)
    if not total:
        return None
    seen = 0
    for ms, c in xs:
        seen += c
        if seen >= 0.95 * total:
            return ms
    return xs[-1][0]


def score(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
          obj: dict[str, Any], label: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """One option: these tables added. Its predicted metrics, and per query."""
    read_ms = obj["table_read_ms"]
    preds, before, after, saved = [], [], [], 0.0
    table_ms = live_ms = 0.0
    serving = [t for t in tables if t.get("verdict") not in ("live", "refused")]
    for r in rows:
        count = r.get("count") or 1
        hit, why = False, None
        for t in serving:
            ok, w = covers(t, r)
            if ok:
                hit = True
                break
            why = why or (w if w != "another source" else None)
        if not serving and tables:
            why = "; ".join(f"{t.get('name')}: {t.get('verdict_message') or t.get('verdict')}"
                            for t in tables)
        already = (r.get("served_by") or {}).get("kind") not in ("live", None)
        ms = r["median_ms"]
        new = min(ms, read_ms) if hit and not already else ms
        saved += (ms - new) * count
        if hit or already:
            table_ms += new * count
        else:
            live_ms += new * count
        before.append((ms, count))
        after.append((new, count))
        preds.append({"option": label, "qid": r["qid"], "source": r.get("source"), "count": count,
                      "bytes": 0 if (hit or already) else r.get("query_cost_bytes"),
                      "before_ms": ms, "predicted_ms": round(new, 1), "covered": hit or already,
                      "why_not": None if hit or already else why})

    def objective_value(xs: list[tuple[float, int]]) -> float | None:
        if obj["objective"] == "p95_ms":
            return p95(xs)
        return round(sum(ms * c for ms, c in xs), 1)

    # The build: about one pass over the base, as the slowest live query on it,
    # scaled by what a check measured (`build_factor`, 1 until calibrated).
    build = 0.0
    for t in serving:
        on = [r["median_ms"] for r in rows if (r.get("shape") or {}).get("sourceName") == t["source"]]
        build += max(on) if on else 0.0
    build *= obj.get("build_factor") or 1.0
    stale = obj["max_staleness_hours"]
    # Builds a day to keep the data within max_staleness_hours: whole builds
    # when the limit is under a day, a fraction (one a week is 1/7) above it.
    per_day = (math.ceil(24 / stale) if stale < 24 else 24 / stale) if stale else 24
    build_day = round(build * per_day, 1)
    # Live queries and builds run on the warehouse. A table read runs where
    # `table_storage` puts the table: the warehouse, or Credible (at the
    # warehouse's price when no Credible price is given; with "either", the
    # cheaper of the two). A table Credible stores is also written by Credible
    # for as long as its build runs, so that time is priced there too.
    # `usd` is what the option costs a day.
    usd = warehouse_usd = credible_usd = build_usd = storage_usd = None
    wh = obj["usd_per_compute_hour"]
    sizes = obj.get("source_bytes") or {}
    # Bytes scanned a day on the warehouse: each live query's measured bytes
    # by how often it ran, and each build. A stored copy reads every column, so
    # its build reads the source's whole size (`source_bytes`); a rollup reads
    # only the columns its queries need, about the most any one of them read.
    live_bytes = sum((p_["bytes"] or 0) * p_["count"] for p_ in preds if not p_["covered"])
    build_bytes = stored_bytes = 0.0
    for t in serving:
        on = [r.get("query_cost_bytes") or 0 for r in rows
              if (r.get("shape") or {}).get("sourceName") == t["source"]]
        most = max(on) if on else 0.0
        full = sizes.get(t["source"]) if t["kind"] == "materialized" else None
        # What a built table actually scanned, from a check, beats any guess.
        measured = (obj.get("build_bytes") or {}).get(t.get("name") or t["source"])
        build_bytes += measured if measured is not None else (full or most)
        stored_bytes += full or 0.0
    bytes_day = round(live_bytes + build_bytes * per_day)
    tb = obj.get("usd_per_tb_scanned")
    cr_set = obj.get("credible_usd_per_compute_hour")
    on_credible = obj.get("table_storage") == "credible" or (
        obj.get("table_storage") == "either" and wh is not None and (cr_set or wh) < wh)
    # Storage: a stored copy holds about its source's size; a rollup's size is
    # not known before a build, so it is left out (and said).
    gb_month = obj.get("credible_usd_per_gb_month") if on_credible else obj.get("usd_per_gb_month")
    if gb_month and stored_bytes:
        storage_usd = round(stored_bytes / 1e9 * gb_month / 30, 4)
    if tb:
        cr = cr_set or 0.0
        build_wh = build_bytes * per_day / 1e12 * tb
        build_cr = build_day / 3_600_000 * cr if on_credible else 0.0
        warehouse_usd = round(bytes_day / 1e12 * tb, 4)
        credible_usd = round(table_ms / 3_600_000 * cr + build_cr, 4)
        build_usd = round(build_wh + build_cr, 4)
    elif wh:
        cr = cr_set or wh
        build_cr = build_day / 3_600_000 * cr if on_credible else 0.0
        warehouse_usd = round((live_ms + build_day + (0 if on_credible else table_ms))
                              / 3_600_000 * wh, 4)
        credible_usd = round((table_ms / 3_600_000 * cr if on_credible else 0.0) + build_cr, 4)
        build_usd = round(build_day / 3_600_000 * wh + build_cr, 4)
    if warehouse_usd is not None:
        usd = round(warehouse_usd + credible_usd + (storage_usd or 0.0), 4)
    why_not = []
    if obj["max_build_ms_per_day"] and build_day > obj["max_build_ms_per_day"]:
        why_not.append(f"builds {build_day:g} ms a day, over max_build_ms_per_day")
    if obj["max_usd_per_day"] and usd is not None and usd > obj["max_usd_per_day"]:
        why_not.append(f"costs ${usd:g} a day, over max_usd_per_day")
    limit = obj.get("max_query_ms")
    over = [p["qid"] for p in preds if limit and p["predicted_ms"] > limit]
    if over:
        why_not.append(f"{len(over)} quer{'y' if len(over) == 1 else 'ies'} still over "
                       f"max_query_ms: {', '.join(over[:5])}")
    if tables and not serving:
        why_not.append("no table would serve: " + "; ".join(
            f"{t.get('verdict_message') or t.get('verdict')}" for t in tables)[:500])
    option = {
        "option": label,
        "kind": ",".join(sorted({t["kind"] for t in tables})) or "none",
        "source": ",".join(sorted({t["source"] for t in tables})),
        "grain": "; ".join(",".join(t["grain"]) for t in tables if t["kind"] == "rollup"),
        "measures": "; ".join(",".join(t["measures"]) for t in tables if t["kind"] == "rollup"),
        "tier": ",".join(sorted({t["tier"] for t in tables})) or "baseline",
        "tables": tables,
        "covered": sum(1 for p in preds if p["covered"]),
        "objective_before": objective_value(before),
        "objective_after": objective_value(after),
        "saved_ms_per_day": round(saved, 1),
        "build_ms": round(build, 1),
        "refreshes_per_day": per_day,
        "build_ms_per_day": build_day,
        "net_ms_per_day": round(saved - build_day, 1),
        # Warehouse time a day, serving and building: the solver's tie-break
        # when no price is set.
        "warehouse_ms_per_day": round(sum(ms * c for ms, c in after) + build_day, 1),
        "warehouse_bytes_per_day": bytes_day,
        "build_bytes": round(build_bytes),
        "build_usd_per_day": build_usd,
        "storage_usd_per_day": storage_usd,
        "staleness_hours": round(24 / per_day, 2),
        "usd_per_day": usd,
        "warehouse_usd_per_day": warehouse_usd,
        "credible_usd_per_day": credible_usd,
        "feasible": not why_not,
        "why_not": "; ".join(why_not) or None,
    }
    return option, preds


EXACT_LIMIT = 16   # candidates tried in every combination; 2**16 scorings is about a second


def choose(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
           obj: dict[str, Any]) -> tuple[list[dict[str, Any]], str]:
    """The set of tables that makes the workload fastest, and how it was found.

    Fastest is the objective: `weighted_ms` (each query's time by how often it
    runs) or `p95_ms`. Cost is a limit, not the goal: a set must meet
    `max_usd_per_day`, `max_build_ms_per_day` and `max_query_ms`. Between two
    sets equally fast, the cheaper wins (dollars a day when priced, warehouse
    time otherwise). With no cost limit, every table that saves any time is
    worth it, so set `max_usd_per_day` to say what speed is worth.

    This is materialized view selection. Up to EXACT_LIMIT useful candidates,
    every combination is scored with score(), so the answer is the fastest
    there is under this file's estimates. Past that, tables are added greedily,
    the one that lowers the objective most first, skipping any that would break
    a cost limit, and the result says it is not proven best. Returns ([], why)
    when no combination meets the limits.
    """
    useful = [t for t in tables if any(covers(t, r)[0] for r in rows
                                       if (r.get("served_by") or {}).get("kind") in ("live", None))]
    limit = obj.get("max_query_ms")
    if limit:
        stuck = [r["qid"] for r in rows if r["median_ms"] > limit
                 and (r.get("served_by") or {}).get("kind") in ("live", None)
                 and not any(covers(t, r)[0] for t in useful)]
        if stuck:
            return [], (f"no candidate table answers {', '.join(stuck[:5])}, which run over "
                        f"max_query_ms live: fix the query or the model, not a table")

    def rank(ts: list[dict[str, Any]]) -> tuple[dict[str, Any], tuple[float, float]]:
        o, _ = score(rows, ts, obj, "x")
        after = o["objective_after"] if o["objective_after"] is not None else math.inf
        spend = o["usd_per_day"] if o["usd_per_day"] is not None else o["warehouse_ms_per_day"]
        return o, (after, spend)

    def affordable(o: dict[str, Any]) -> bool:
        return not ((obj.get("max_usd_per_day") and o["usd_per_day"] is not None
                     and o["usd_per_day"] > obj["max_usd_per_day"])
                    or (obj.get("max_build_ms_per_day")
                        and o["build_ms_per_day"] > obj["max_build_ms_per_day"]))

    if len(useful) <= EXACT_LIMIT:
        best, best_key = None, (math.inf, math.inf)
        for mask in range(1 << len(useful)):
            ts = [t for i, t in enumerate(useful) if mask >> i & 1]
            o, key = rank(ts)
            if o["feasible"] and key < best_key:
                best, best_key = ts, key
        if best is None:
            return [], "no combination of the candidates meets every limit"
        return best, f"exact: every combination of {len(useful)} candidates tried"
    chosen: list[dict[str, Any]] = []
    while True:
        _, now = rank(chosen)
        steps = []
        for t in useful:
            if t in chosen:
                continue
            o, key = rank(chosen + [t])
            if affordable(o) and key < now:
                steps.append((key, t))
        if not steps:
            break
        chosen.append(min(steps, key=lambda s: s[0])[1])
    ok = rank(chosen)[0]["feasible"]
    return (chosen if ok else []), (f"greedy over {len(useful)} candidates: not proven the fastest"
                                   + ("" if ok else "; it found none that meets every limit"))


def options(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
            obj: dict[str, Any], candidate: bool) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Each table alone, every table together, and the baseline, ranked by the
    objective (lowest first), feasible options before the rest."""
    sets = [("baseline", [])]
    if candidate:
        sets.append(("candidate", tables))
    else:
        sets += [(f"rollup-{t['source']}-{'-'.join(t['grain']) or 'total'}", [t]) for t in tables]
        if len(tables) > 1:
            sets.append(("all", tables))
    solved: tuple[list[dict[str, Any]], str] | None = None
    if not candidate and tables:
        solved = choose(rows, tables, obj)
        if solved[0]:
            sets.append(("fastest", solved[0]))
    got = [score(rows, ts, obj, name) for name, ts in sets]
    opts = [o for o, _ in got]
    for o in opts:
        if o["option"] == "fastest":
            o["how_found"] = solved[1]
    if solved and not solved[0]:
        opts.append({**score(rows, [], obj, "fastest")[0], "feasible": False,
                     "why_not": solved[1], "how_found": solved[1]})
    preds = [p for _, ps in got for p in ps]
    opts.sort(key=lambda o: (not o["feasible"], o["option"] != "fastest",
                             o["objective_after"] if o["objective_after"]
                             is not None else math.inf, -o["net_ms_per_day"], o["option"]))
    return opts, preds


# ------------------------------------------------------------------ check (learn)

def check(sim: dict[str, Any], replay_rows: list[dict[str, Any]],
          builds: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Each guess of the simulation's first non-baseline option against a
    replay of the built candidate: which table answered each query and in how
    long, and what each table took to build (`builds`, the replay's
    `materialization.builds`).

    `guesses` ranks the three estimates by how far each moved the predicted
    warehouse time a day, so the one to improve first is on top. `calibration`
    is what was measured, for the next `simulate --calibrate`."""
    opt = next((o for o in sim["options"] if o["option"] != "baseline"), None)
    if not opt:
        raise SystemExit("the simulation has no option to check")
    measured = {r["qid"]: r for r in replay_rows}
    out = []
    for p in sim["predictions"]:
        if p["option"] != opt["option"] or p["qid"] not in measured:
            continue
        m = measured[p["qid"]]
        kind = (m.get("served_by") or {}).get("kind")
        out.append({"qid": p["qid"], "count": p.get("count") or 1,
                    "predicted_covered": p["covered"],
                    "answered_by_table": kind not in ("live", None),
                    "predicted_ms": p["predicted_ms"], "measured_ms": m["median_ms"],
                    "error_ms": round(m["median_ms"] - p["predicted_ms"], 1)})
    wrong = [c for c in out if c["predicted_covered"] != c["answered_by_table"]]
    hits = [c for c in out if c["answered_by_table"] and c["predicted_covered"]]
    read = sorted(c["measured_ms"] for c in hits)
    served = {t.get("name") for t in opt.get("tables") or [] if t.get("kind") != "refused"}
    built = [b for b in builds or [] if b.get("source") in served and b.get("buildMs") is not None]
    measured_build = sum(b["buildMs"] for b in built) if built else None
    per_day = opt.get("refreshes_per_day") or 1
    guesses = [
        {"guess": "table_read_ms: how long a query a table answers takes",
         "error_ms_per_day": round(sum((c["measured_ms"] - c["predicted_ms"]) * c["count"]
                                       for c in hits), 1)},
        {"guess": "which queries a table answers (the router's grain rule)",
         "error_ms_per_day": round(sum((c["measured_ms"] - c["predicted_ms"]) * c["count"]
                                       for c in wrong), 1)}]
    if measured_build is not None:
        guesses.append({"guess": "build time: about the slowest live query on the source",
                        "error_ms_per_day": round((measured_build - opt["build_ms"]) * per_day, 1)})
    guesses.sort(key=lambda g: -abs(g["error_ms_per_day"]))
    calibration = {}
    if read:
        calibration["table_read_ms"] = read[len(read) // 2]
    if measured_build is not None and opt.get("build_ms"):
        calibration["build_factor"] = round(
            measured_build / opt["build_ms"] * sim["objective"].get("build_factor", 1.0), 4)
    scanned = {str(b["source"]): b["scannedBytes"] for b in built
               if b.get("scannedBytes") is not None}
    if scanned:
        calibration["build_bytes"] = scanned
    return {"option": opt["option"], "queries": len(out), "coverage_wrong": wrong,
            "measured_table_read_ms": calibration.get("table_read_ms"),
            "assumed_table_read_ms": sim["objective"]["table_read_ms"],
            "predicted_build_ms": opt.get("build_ms"), "measured_build_ms": measured_build,
            "guesses": guesses, "calibration": calibration, "per_query": out}


def calibrate(obj: dict[str, Any], path: pathlib.Path) -> dict[str, Any]:
    """The objective with what a check measured in place of the guesses."""
    cal = json.loads(path.read_text()).get("calibration") or {}
    return {**obj, **{k: v for k, v in cal.items() if v is not None},
            "calibratedFrom": str(path)}


# ------------------------------------------------------------------ output

TEMPLATE = HERE.parent / "templates" / "speed-options-package"


def csv_value(v: Any) -> Any:
    # yes/no, not True/False, which DuckDB would read as a boolean column.
    return ("yes" if v else "no") if isinstance(v, bool) else v


def write_csvs(dir_: pathlib.Path, sim: dict[str, Any]) -> None:
    for name, cols, rows in (("options.csv", OPTION_COLUMNS, sim["options"]),
                             ("predictions.csv", PREDICTION_COLUMNS, sim["predictions"])):
        with (dir_ / name).open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            w.writeheader()
            w.writerows({k: csv_value(v) for k, v in r.items()} for r in rows)


def write(dir_: pathlib.Path, sim: dict[str, Any]) -> None:
    dir_.mkdir(parents=True, exist_ok=True)
    (dir_ / "options.json").write_text(json.dumps(sim, indent=1, default=str))
    write_csvs(dir_, sim)


def write_package(dir_: pathlib.Path, sim: dict[str, Any]) -> pathlib.Path:
    """The options app (step 5): the template's model and page over this
    simulation's options, predictions and assumptions. Serve it like any
    package; it holds queries' shapes and times, no answer."""
    pkg = dir_ / "package"
    if pkg.exists():
        shutil.rmtree(pkg)
    shutil.copytree(TEMPLATE, pkg)
    write_csvs(pkg, sim)
    with (pkg / "assumptions.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["kind", "text"])
        w.writerow(["objective", report(sim).splitlines()[0].capitalize() + "."])
        for a in sim["assumptions"]:
            w.writerow(["assumption", a])
    return pkg


def report(sim: dict[str, Any]) -> str:
    o = sim["objective"]
    lines = [f"objective: lower {o['objective']}"
             + (f", data at most {o['max_staleness_hours']:g} h old" if o["max_staleness_hours"] else "")
             + (f", builds at most {o['max_build_ms_per_day']:g} ms a day" if o["max_build_ms_per_day"] else "")
             + (f", at most ${o['max_usd_per_day']:g} a day" if o["max_usd_per_day"] else "")
             + (f", every query under {o['max_query_ms']:g} ms" if o.get("max_query_ms") else ""), ""]
    for x in sim["options"]:
        usd = "" if x["usd_per_day"] is None else f", ${x['usd_per_day']:g}/day"
        gb = f", {x['warehouse_bytes_per_day'] / 1e9:,.0f} GB/day scanned"
        lines.append(f"  {'ok ' if x['feasible'] else 'NO '} {x['option']:<44} "
                     f"{o['objective']} {x['objective_before']} -> {x['objective_after']}, "
                     f"{x['covered']} queries answered by a table, build {x['build_ms_per_day']:g} "
                     f"ms/day, net {x['net_ms_per_day']:g} ms/day{gb}{usd}"
                     + (f"  ({x['why_not']})" if x["why_not"] else ""))
    stuck = sim.get("unmergeable") or []
    if stuck:
        share = sum(r["weighted_ms"] for r in stuck) / max(sim.get("weighted_ms") or 1, 1)
        lines += ["", f"no rollup can answer {len(stuck)} queries ({share:.0%} of the weighted time): "
                      f"a measure they use cannot be added up across rollup rows. A table at the "
                      f"grain of the value counted (a model change), or a stored copy of the source, "
                      f"can:"]
        for r in stuck[:12]:
            lines.append(f"  {r['qid']}: {r['why']}")
    found = next((x.get("how_found") for x in sim["options"] if x["option"] == "fastest"), None)
    if found:
        lines += ["", f"fastest: the lowest {o['objective']} within every limit, cost included; "
                      f"the cheaper of two equally fast ({found})"]
    lines += ["", "assumptions:"] + [f"  - {a}" for a in sim["assumptions"]]
    return "\n".join(lines)


def assumptions(obj: dict[str, Any], tier: str) -> list[str]:
    out = [f"a query a new table answers takes table_read_ms = {obj['table_read_ms']:g} ms "
           f"(measured once built; check with --check)",
           "a build takes about as long as the slowest live query on the same source",
           ("a stored copy's build reads its source's whole size (source_bytes"
            + (f": {', '.join(sorted(obj['source_bytes']))}" if obj.get("source_bytes") else
               " is unset, so it reads only as much as the largest query, which is too low")
            + "); a rollup's build reads about as much as the largest query on its source"),
           ("a table Credible stores is written by Credible for the whole build, priced at "
            "credible_usd_per_compute_hour" if obj.get("table_storage") in ("credible", "either")
            else "builds run on the warehouse only"),
           ("a build is an ordinary query: its rows come back the way any query's result does, "
            "with no separate transfer charge; a build that fails still scans, and is not priced"),
           "each query's count is how often it runs in a day",
           ("tables refresh every " + (f"{obj['max_staleness_hours'] if obj['max_staleness_hours'] >= 24 else 24 / math.ceil(24 / obj['max_staleness_hours']):g} h "
                                       "to meet max_staleness_hours" if obj["max_staleness_hours"]
                                       else "hour (no max_staleness_hours set)")),
           ("a stored copy's storage is priced at its source's size; a rollup's size is not "
            "known before a build, so it is not priced"
            if (obj.get("credible_usd_per_gb_month") or obj.get("usd_per_gb_month"))
            and obj.get("source_bytes") else
            "storage is not priced: set source_bytes and a usd_per_gb_month price to price it"),
           *([f"calibrated from {obj['calibratedFrom']}: table_read_ms and build_factor = "
              f"{obj.get('build_factor', 1):g} are what that check measured"]
             if obj.get("calibratedFrom") else []),
           (f"table_storage is {obj.get('table_storage') or 'warehouse'}: "
            + ("live queries, builds and table reads are priced on the warehouse"
               if obj.get("table_storage") in (None, "warehouse") else
               "live queries and builds are priced on the warehouse, table reads on Credible at "
               + (f"credible_usd_per_compute_hour = {obj['credible_usd_per_compute_hour']:g}"
                  if obj.get("credible_usd_per_compute_hour")
                  else "the warehouse's price (no credible_usd_per_compute_hour set)")
               + (" when that is cheaper" if obj.get("table_storage") == "either" else "")))]
    if tier == "estimate":
        out.append("which queries a rollup answers follows the router's grain rule, and which "
                   "measures it can merge (a sum, count(), min, max, and arithmetic over them) "
                   "is read from the model's text; a dry run or a build is the router's own word")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", required=True)
    ap.add_argument("--from", dest="from_run", help="the query replay to simulate against")
    ap.add_argument("--candidate", type=pathlib.Path,
                    help="an edited package directory, dry-run published to read its tables")
    ap.add_argument("--check", help="a simulation's label, to compare with --against")
    ap.add_argument("--against", help="with --check: a replay of the built candidate")
    ap.add_argument("--calibrate", type=pathlib.Path,
                    help="a check file (simulations/<sim>/check-<replay>.json): use what it "
                         "measured for table_read_ms and the build time")
    ap.add_argument("--label", default=None)
    ap.add_argument("--package", action="store_true",
                    help="also write the options app, a servable package, under the simulation")
    a = ap.parse_args(argv)
    cfg = config.load(pathlib.Path(a.set_dir))
    runs, sims = cfg.workdir() / "runs", cfg.workdir() / "simulations"
    if a.check:
        if not a.against:
            raise SystemExit("--check needs --against <replay label>")
        sim = json.loads((sims / a.check / "options.json").read_text())
        meta = json.loads((runs / a.against / "run.json").read_text())
        got = check(sim, read_replay(runs / a.against),
                    (meta.get("materialization") or {}).get("builds"))
        out = sims / a.check / f"check-{a.against}.json"
        out.write_text(json.dumps(got, indent=1))
        print(f"{got['queries']} predictions checked against {a.against}: "
              f"{len(got['coverage_wrong'])} wrong about which table answers; a table answered in "
              f"{got['measured_table_read_ms']} ms (assumed {got['assumed_table_read_ms']:g}); "
              f"the build took {got['measured_build_ms']} ms (assumed {got['predicted_build_ms']})")
        print("which guess was furthest off, in warehouse ms a day:")
        for g in got["guesses"]:
            print(f"  {g['error_ms_per_day']:+g}  {g['guess']}")
        print(f"next: simulate --from <replay> --calibrate {out}")
        for c in got["coverage_wrong"]:
            print(f"  {c['qid']}: predicted {'a table' if c['predicted_covered'] else 'live'}, "
                  f"measured {'a table' if c['answered_by_table'] else 'live'}")
        return 0 if not got["coverage_wrong"] else 1
    if not a.from_run:
        raise SystemExit("--from <replay label> is required")
    obj = objective(cfg)
    if a.calibrate:
        obj = calibrate(obj, a.calibrate)
    rows = read_replay(runs / a.from_run)
    repo = cfg.get("model", "repo")
    if repo and not pathlib.Path(repo).is_dir():
        # Without the model's text every measure reads as one a rollup can
        # hold, which proposes rollups the router refuses.
        raise SystemExit(f"Invalid eval.toml on 'model.repo': expected the model's directory, "
                         f"got {repo}, which does not exist. Fix: repo = \"../my-model\", "
                         f"relative to eval.toml")
    kinds = measure_kinds(pathlib.Path(repo) if repo else None)
    if not repo:
        print("note: no [model] repo, so every measure is assumed one a rollup can hold; "
              "set it to read which cannot (distinct counts, averages)", file=sys.stderr)
    for r in rows:
        r["unmergeable"] = unmergeable(r.get("shape"), kinds)
    errors: list[str] = []
    if a.candidate and not local_server(cfg.model_publisher()):
        raise SystemExit(
            f"--candidate dry-runs a publish of the directory by its path, which only a server on "
            f"this machine can read; {cfg.model_publisher()} is not one. Fix: on a hosted server, "
            f"publish the candidate as its own package (or a version not made latest), wait for its "
            f"build, and replay it with --package or --target-version; or dry-run against a local "
            f"Publisher serving the same model")
    if a.candidate:
        tables, errors = dry_run_tables(cfg.model_publisher(), cfg.get("model", "environment"),
                                        f"{cfg.get('model', 'package')}-sim", a.candidate.resolve())
    else:
        tables = proposed_tables(rows)
    tier = "dry-run" if a.candidate else "estimate"
    opts, preds = options(rows, tables, obj, bool(a.candidate))
    label = a.label or f"sim-{a.from_run}"
    sim_stuck = [{"qid": r["qid"], "why": "; ".join(r["unmergeable"]),
                  "weighted_ms": r["median_ms"] * (r.get("count") or 1)}
                 for r in rows if r.get("unmergeable")]
    sim = {"label": label, "from": a.from_run, "candidate": str(a.candidate) if a.candidate else None,
           "unmergeable": sim_stuck,
           "weighted_ms": sum(r["median_ms"] * (r.get("count") or 1) for r in rows),
           "tier": tier, "objective": obj, "assumptions": assumptions(obj, tier),
           "packageErrors": errors, "options": opts, "predictions": preds}
    write(sims / label, sim)
    print(report(sim))
    if a.package:
        print(f"\noptions app: {write_package(sims / label, sim)}")
    for e in errors:
        print(f"  ! the candidate package reports: {e}")
    print(f"\n{sims / label / 'options.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
