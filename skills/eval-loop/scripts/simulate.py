#!/usr/bin/env python3
"""Predict what a table would do for the workload, before building it. Stdlib only.

  python3 eval.py simulate --set <set-dir> --from perf-01                    # options from the replay
  python3 eval.py simulate --set <set-dir> --from perf-01 --candidate <dir>  # one edited package, dry-run
  python3 eval.py simulate --set <set-dir> --check sim-01 --against perf-02  # prediction vs measurement

It reads a query replay (`--from`), whose results hold each query's time, how
often it ran, what answered it and its shape (the path report's grouped-by,
filtered-by and measures), and the speed objective in eval.toml's
[performance] section.

**The goal** (`objective = "targets"`, the default) is the cheapest option
that meets every domain's targets (domains.py): how old each domain's data
may be (`freshness_hours`), and how slow its slowest 5% of runs, each report
tile and each report's load may be (`tail_ms`). An option that misses one is
not feasible; when none meets them, `closest` misses by least. Each table
refreshes as often as its domain's freshness needs.

`objective = "latency"` is lower latency for each query a person runs: the share of runs over `slow_query_ms` (one second),
then the p95, then the p50, with every answer unchanged. Building tables is a
limit, not a cost weighed against the time saved: tables refresh every
`max_staleness_hours` (daily by default) and a day's builds must fit
`max_build_ms_per_day` (one hour by default). A workload's counts say which
queries matter most; they never decide whether a table is worth building,
because a demo's queries run once where a customer's run a thousand times.

**Options from the replay** (no `--candidate`), in the forms `[performance]
serving` allows (`proposes`): in the warehouse, for each source, a stored copy
of the source (`#(materialize)`: the same source, read from a table in its own
warehouse) and `#(rollup)` grains: the grain of each query still answered
live, and the lattice of grain clusters, the union of each pair and triple of
mergeable queries' grains (a field only a distinct count needs, such as a
checklist id, never widens one); a rollup whose grain holds another's and
covers the same queries is dropped, and at most LATTICE_CAP (12) a source are
kept, before any is counted (`--count-rows` spends one query on each); in
the lake, an `#(extract)` of each source a live query reads (extracts.py).
`storage=` is never proposed.

**Exact stored results**, by default: for each live query over
`slow_query_ms` that no candidate rollup or stored copy serves under it, a
stored result (`#(materialize)` on the view or named query it calls as
written, else the query made a named query with `#(materialize)`, and its
caller rewritten to `run:` it). Never one whose result nests, that reads a
given, or over a source behind a row-level gate: Publisher builds none of
those. Each is a model change (`changes_shape`), and the report prints the
line to add. `--no-answers` or `[performance] stored_results = false` turns
them off; `--answers` proposes one for every live query. A rollup at grain G holding measures M answers a query on the same
source when every field the query groups or filters by is in G and every
measure it uses is in M. That is the router's rule, so which queries a table
answers is close to exact; the router may still refuse a measure that cannot
be merged (a distinct count, an average), which only a dry run or a build
shows. A stored copy answers any query on its source, distinct counts
included, when every source the query reads through a join is stored in the
same option. The time of a query a table answers is not known before a build:
`table_read_ms` stands in for a small table, and a large stored copy's time
is its rows over a measured read speed (costmodel.stored_read_ms). A build is assumed to take about as long as
the slowest live query on the same source, to read the whole source for a
stored copy (`source_bytes`) or about the largest query for a rollup, and to
run often enough to keep the data within `max_staleness_hours`. Every assumption is written into the output.

The option `fastest` is the set of tables with the lowest objective that meets
every limit; cost (`max_usd_per_day`) is a limit, and breaks ties. Each table
in it earns its place: without it some run is back over `slow_query_ms`, the
objective is worse by more than `min_table_gain` (20%; its own number,
not the keep rule's band), or the workload loses at least `min_table_saved_ms_per_day`
(10 s) of query time a day. `pareto` in options.json is the search's Pareto
front: the sets it scored that no other beats on the objective, the table
count and the build time a day all at once.

**Surfaces.** Each option reports, per surface the workload names (a
replay's `surfaces`, a workload line's `surface`), its p95, its share of runs
over `slow_query_ms` and its open time if its queries load together: on the
package's own DuckDB queries run one at a time, so the open time is the sum
of its tiles; on a warehouse they load in waves on parallel slots
(domains.py). A surface counts as a report where a query has no `report`.

**A candidate** (`--candidate <package-dir>`): the edited package is published
as a dry run (`POST …/packages?dryRun=true`), which builds nothing. Its build
plan names each table's grain and measures, and its serve verdicts say
whether each would serve. A table whose verdict is `live` answers nothing.

**Exact coverage** (`--served <replay>`): a query replay of the candidate on
a server that simulates materialization (`--materialize-simulate` with
`--watch-env`, over direct connections). Its path reports name the table the
router picked for each query, so which queries each table answers is read
from them (`coverage_basis: exact`) instead of the grain rule (`predicted`).
The times in that replay are live, so they are never used as a table's time.

**How each number is known.** Every option carries `basis`: for each number,
`exact` (measured, counted, or read off a simulated replay), `predicted`
(estimated here, with a `band` where there is one), or `not_knowable_locally`
(it depends on the host, such as freshness under its build times). The CSV
keeps the tradeoff table's columns (queries and runs served, rows, size, build
cost a day, time saved a day, whether the model's shape changes) with their
basis beside them. This is the labelling the materialization design asks for.

**Collation** (`--server-log <publisher.log>`): Publisher logs each BigQuery
source whose collation probe failed, and answers live any query that compares
one of its strings. It reports this in no response, so the forecast reads the
log of the server the replay ran on. Those queries are forecast live on every
table. Without a log, a stored read no replay checked says "collation unknown".

**A check** (`--check <sim-label> --against <replay>`): step 7. It is the
design's `compare` in miniature: a prediction against the measured build. Each predicted
query is compared with what the replay measured: which table answered it, and
its time. The gaps are what to correct: `table_read_ms`, the build estimate,
or the coverage rule. A replay under simulated materialization measured no
table read, so `--against` and `--calibrate` refuse one, and the measured
replays a forecast reads leave it out.

Writes `<workdir>/simulations/<label>/` (default `sim-<replay>`, and
`sim-<replay>-candidate` for a `--candidate` run, so a dry run never
overwrites the options it is checked beside): `options.json` (the options, every
prediction and the assumptions), `options.csv` and `predictions.csv` (for the
options app), and prints the options against the objective.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import collections
import csv
import datetime
import itertools
import json
import math
import pathlib
import posixpath
import re
import shutil
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterable

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import access_gates  # noqa: E402
import config  # noqa: E402
import cost_report  # noqa: E402
import costmodel  # noqa: E402
import domains  # noqa: E402
import dry_run_bytes  # noqa: E402
import extracts  # noqa: E402
import lookups  # noqa: E402
import shared_keys  # noqa: E402
import rules  # noqa: E402
from boxes import speed_rules  # noqa: E402

OBJECTIVES = ("targets", "latency", "weighted_ms", "p95_ms")
MAX_GRAIN = 6
OPTION_COLUMNS = ["option", "kind", "source", "grain", "measures", "tier", "covered",
                  "objective_before", "objective_after",
                  "p50_before_ms", "p50_after_ms", "p95_before_ms", "p95_after_ms",
                  "slow_share_before", "slow_share_after", "slow_query_ms", "faster_queries",
                  "saved_ms_per_day", "build_ms",
                  "refreshes_per_day", "build_ms_per_day", "max_build_ms_per_day",
                  "staleness_hours",
                  "usd_per_day", "price_basis", "warehouse_usd_per_day", "lake_usd_per_day",
                  "warehouse_ms_per_day", "warehouse_bytes_per_day", "build_bytes",
                  # The day's least and most, and the reads that pay for one refresh (pays_for_itself).
                  "warehouse_bytes_basis", "warehouse_bytes_per_day_low", "warehouse_bytes_per_day_high",
                  "warehouse_ms_per_day_low", "warehouse_ms_per_day_high",
                  "usd_per_day_low", "usd_per_day_high", "reads_per_refresh",
                  "break_even_reads_per_refresh_low", "break_even_reads_per_refresh_high",
                  "pays_for_builds",
                  "build_usd_per_day", "storage_usd_per_day", "feasible", "why_not",
                  "how_found",
                  # The design's tradeoff table (materialization-dev-experience-design.md,
                  # step 3), each number with how it is known.
                  "queries_served", "runs_served", "coverage_basis", "rows", "rows_basis",
                  "stored_bytes", "size_basis", "build_basis", "build_bytes_high",
                  "objective_basis", "objective_low", "objective_high", "freshness_basis",
                  "changes_shape", "basis",
                  # Physical units, what the apps show: BigQuery bytes a day
                  # live and for builds, lake seconds, failing queries.
                  "live_bytes_per_day", "build_bytes_per_day", "lake_compute_seconds_per_day",
                  "stored_bytes_basis", "queries_failing", "queries_served_live", "scan_ratio",
                  "locations"]
PREDICTION_COLUMNS = ["option", "qid", "source", "count", "bytes", "before_ms", "predicted_ms",
                      "covered", "table", "why_not", "bytes_basis", "ran_on", "fails"]


# ------------------------------------------------------------------ inputs

def read_replay(run: pathlib.Path) -> list[dict[str, Any]]:
    """The replay's timed queries, errors left out. A query whose answerer
    is unknown (a server too old to report a path) is left out too, with a
    warning: counting it as live would credit a table with a speedup it may
    already have."""
    path = run / "results.jsonl"
    if not path.is_file():
        raise SystemExit(f"{run} has no results.jsonl: --from must name a query replay. "
                         f"Fix: eval.py query-replay --set <set-dir> --label perf-01")
    usable, unknown, timed = timed_rows(config.read_jsonl(path))
    if unknown:
        print(f"  ! {len(unknown)} of {timed} queries in {run.name} do not say what answered "
              f"them ({', '.join(unknown[:5])}); left out. Fix: replay on a server that reports "
              f"a path (0.13 or later)", file=sys.stderr)
    return usable


def timed_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[str], int]:
    """The replay rows a forecast reads: timed, with no error, and saying what
    answered them. Also the qids left out for not saying, and how many were timed."""
    rows = [r for r in rows if not r.get("error") and r.get("median_ms") is not None]
    unknown = [r["qid"] for r in rows if rules.kind(r) is None]
    return [r for r in rows if rules.kind(r) is not None], unknown, len(rows)


def replays_newest_first(runs: pathlib.Path, package: str | None = None) -> list[str]:
    """Every query replay in the workdir that a table answered a query in,
    newest first; with `package`, only replays of that package (a workdir
    shared by several targets holds others' replays, whose read speeds are
    not this target's). A replay under simulated materialization timed its
    tables on live, so it measured no table read and is left out."""
    out = []
    for d in runs.iterdir() if runs.is_dir() else []:
        meta, res = d / "run.json", d / "results.jsonl"
        if not (meta.is_file() and res.is_file()):
            continue
        m = json.loads(meta.read_text())
        if m.get("phase") != "query-replay":
            continue
        if package and m.get("package") not in (None, package):
            continue
        rows = config.read_jsonl(res)
        if simulated_replay(rows, m):
            continue
        if any(rules.kind(r) not in (rules.LIVE, None) for r in rows):
            out.append((m.get("started") or "", d.name))
    return [n for _, n in sorted(out, reverse=True)]


def sim_label(from_run: str, candidate: bool = False, label: str = "", hand: bool = False) -> str:
    """The simulation's label, and so its folder's name: `label`, or `sim-` and the
    replay's own name, never the path it was given by (an absolute --from
    made the folder a path under simulations/). A `--candidate` run ends in
    `-candidate`: it simulates the same replay, and under the baseline's
    name it overwrote the options.json that `R options` had recorded. A
    `--tables` run (`hand`) ends in HAND_TABLES for the same reason, under a label
    of its own too: the ending is how record.py and the app know that its
    options are not the run's to choose from."""
    out = label or f"sim-{pathlib.Path(str(from_run).rstrip('/')).name}" + ("-candidate" if candidate else "")
    return out + speed_rules.HAND_TABLES if hand and not speed_rules.hand_written(out) else out


CONNECTION_READ = re.compile(r"\b([A-Za-z_]\w*)\.(?:table|sql)\s*\(")


def connection_dialects(configs: list[pathlib.Path]) -> dict[str, str]:
    """Connection name -> type (bigquery, duckdb, ...) from the first of
    `configs` (publisher.config.json files) that names it."""
    out: dict[str, str] = {}
    for f in configs:
        try:
            data = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        conns = list(data.get("connections") or [])
        for env in data.get("environments") or []:
            conns += list(env.get("connections") or [])
        for c in conns:
            if isinstance(c, dict) and c.get("name") and c.get("type"):
                out.setdefault(str(c["name"]), str(c["type"]).lower())
    return out


def model_dialects(repo: pathlib.Path | None, configs: list[pathlib.Path]) -> set[str | None] | None:
    """The dialect of each connection the model reads a table or SQL from
    (`duckdb.table(...)`), by the server's config: None in the set for a
    connection no config names, except `duckdb`, Publisher's built-in. None
    when there is no model text to read. A dry run's build plan and a replay
    carry no dialect, so the model and the config are where it is known."""
    if not repo or not repo.is_dir():
        return None
    conns = {m.group(1) for f in config.malloy_files(repo)
             for m in CONNECTION_READ.finditer(rules.code_only(f.read_text()))}
    if not conns:
        return None
    types = connection_dialects(configs)
    return {types.get(c) or ("duckdb" if c == "duckdb" else None) for c in conns}


def objective_dialects(cfg: Any) -> set[str | None] | None:
    """model_dialects for the set's [model] repo, read through the config
    beside the package, above it, and the model server's own."""
    try:
        repo = cfg.get("model", "repo")
        if not repo:
            return None
        repo = pathlib.Path(repo)
        configs = [repo / "publisher.config.json", repo.parent / "publisher.config.json"]
        try:
            root = cfg.server_root("model")
            if isinstance(root, pathlib.Path):
                configs.append(root / "publisher.config.json")
        except Exception:  # noqa: BLE001 - no server root: the package's own configs
            pass
        return model_dialects(repo, configs)
    except (KeyError, TypeError, OSError):
        return None


def serial_dialects(dialects: set[str | None] | None) -> bool:
    """Whether every connection the model reads is Publisher's own DuckDB,
    which serializes queries on one session (a dashboard's tiles then load
    one after another). False when any is another dialect or unknown."""
    return bool(dialects) and all(d == "duckdb" for d in dialects)


def objective(cfg: Any) -> dict[str, Any]:
    """The speed objective from [performance], with every default said."""
    get = lambda k: cfg.get("performance", k)  # noqa: E731
    obj = get("objective")
    if obj not in OBJECTIVES:
        raise SystemExit(f"Invalid eval.toml on 'performance.objective': expected one of "
                         f"{', '.join(OBJECTIVES)}, got {obj!r}. Fix: objective = \"latency\"")
    # The per-domain targets (domains.py). Their package freshness is the
    # staleness every table refreshes to unless its domain says otherwise.
    targets = {**domains.settings(get), "serving": config.table_storage(cfg)}
    dialects = objective_dialects(cfg)
    # A package's own DuckDB runs one query at a time, so a surface's tiles
    # load one after another: its open time is their sum (domains.load_ms).
    targets["warehouse_serial"] = serial_dialects(dialects)
    stored = get("stored_results")
    if stored not in (None, True, False):
        raise SystemExit(f"Invalid eval.toml on 'performance.stored_results': expected true or false, got "
                         f"{stored!r}. Fix: stored_results = false")
    # A warehouse price the set leaves unset is estimated at public list
    # prices (costmodel.with_list_prices), and every option says so; not on
    # a model whose connections are all a dialect with no list price.
    return costmodel.with_list_prices(dialects=dialects, obj={"objective": obj, "targets": targets,
            "dialects": sorted(d or "unknown" for d in dialects) if dialects else None,
            # Exact stored results (stored_results): on unless set false.
            "stored_results": stored is not False,
            "min_table_saved_ms_per_day": get("min_table_saved_ms_per_day"),
            "min_table_gain": get("min_table_gain"),
            "max_staleness_hours": targets["freshness_hours"],
            "freshness_set": config.freshness_set(cfg),
            "max_build_ms_per_day": get("max_build_ms_per_day"),
            "max_usd_per_day": get("max_usd_per_day"),
            "usd_per_compute_hour": get("usd_per_compute_hour"),
            "usd_per_tb_scanned": get("usd_per_tb_scanned"),
            "usd_per_tib_scanned": get("usd_per_tib_scanned"),
            "lake_usd_per_compute_hour": get("lake_usd_per_compute_hour"),
            "lake_usd_per_gb_month": get("lake_usd_per_gb_month"),
            "usd_per_gb_month": get("usd_per_gb_month"),
            "source_bytes": get("source_bytes") or {},
            "warehouse_billing": get("warehouse_billing"),
            "min_bytes_per_query": get("min_bytes_per_query"),
            "auto_suspend_seconds": get("auto_suspend_seconds"),
            "min_resume_seconds": get("min_resume_seconds"),
            "active_hours_per_day": get("active_hours_per_day"),
            "cache_hit_rate": get("cache_hit_rate") or {},
            "cache_ms": get("cache_ms"),
            "max_cost_vs_baseline": get("max_cost_vs_baseline"),
            "max_bytes_per_day": get("max_bytes_per_day"),
            "free_tib_per_month": get("free_tib_per_month"),
            "lake_free_compute_hours_per_month": get("lake_free_compute_hours_per_month"),
            "lake_free_storage_gb": get("lake_free_storage_gb"),
            "small_table_rows": get("small_table_rows"),
            "allow_model_changes": get("allow_model_changes") is True,
            # On unless set false: Publisher stores a distinct count whose
            # field is in the grain (#2140), and without it a workload of
            # distinct counts has no rollup that covers it.
            "rollup_distinct_counts": get("rollup_distinct_counts") is not False,
            "table_read_ms": get("table_read_ms"),
            # Which of the forecast's measured numbers eval.toml sets to
            # something other than the built-in value (calibration()).
            "speeds_set": sorted(k for k in SPEED_KEYS if get(k) is not None
                                 and get(k) != config.BUILTIN.get(("performance", k))),
            "slow_query_ms": get("slow_query_ms"),
            "latency_band": get("latency_band"),
            "stored_scan_rows_per_second": get("stored_scan_rows_per_second"),
            "stored_distinct_rows_per_second": get("stored_distinct_rows_per_second"),
            "table_storage": config.table_storage(cfg),
            "table_storage_set": config.table_storage_set(cfg),
            "max_query_ms": get("max_query_ms")})


# ------------------------------------------------------------------ measures

MEASURE_BLOCK = re.compile(r"\bmeasure:(.*?)(?=\n\s*(?:dimension:|measure:|view:|join_\w+:|primary_key:|"
                           r"where:|rename:|except:|accept:|query:|source:|\})|\Z)", re.S)
MEASURE_NAME = re.compile(r"(?:^|,)\s*([A-Za-z_]\w*)\s+is\s+", re.M)


def measure_defs(text: str) -> dict[str, str]:
    """Every measure the text declares, name -> expression (each definition,
    when a name is declared twice, on its own line). A `measure:` block may
    hold several definitions, by newline or by comma, each after its own
    `#(doc)` or other tag line; the tags and comments are not part of any."""
    defs: dict[str, str] = {}
    for block in MEASURE_BLOCK.finditer(text):
        body = "\n".join(l for l in block.group(1).splitlines()
                         if not l.strip().startswith(("#", "//")))
        starts = list(MEASURE_NAME.finditer(body))
        for i, m in enumerate(starts):
            end = starts[i + 1].start() if i + 1 < len(starts) else len(body)
            expr = body[m.end():end].strip().rstrip(",").strip()
            if expr:
                n = m.group(1)
                defs[n] = f"{defs[n]}\n{expr}" if n in defs else expr
    return defs
# What the server's rollup grammar refuses (NOT_MERGEABLE_AGGREGATES and
# the ungrouped aggregates in packages/server/src/service/materialization/
# plan/rollup_measure_grammar.ts). Keep the two lists the same.
NOT_MERGEABLE = (
    (re.compile(r"\bcount\s*\(\s*[^)\s]"), "a distinct count (count(x))"),
    (re.compile(r"\.avg\s*\(|\bavg\s*\("), "an average"),
    (re.compile(r"\b(percentile_cont|percentile|median|stddev|variance|string_agg_distinct|"
                r"string_agg|count_distinct|approx_\w+)\s*\(", re.I),
     "an aggregate that cannot be added up"),
    (re.compile(r"\b(all|exclude)\s*\("), "an ungrouped aggregate (all or exclude)"),
)


DISTINCT_OF_FIELD = re.compile(r"^count\s*\(\s*([A-Za-z_][\w.]*)\s*\)$")


def distinct_needs(repo: pathlib.Path | None) -> dict[str, set[str] | None]:
    """Each measure a rollup can hold once its grain has the right fields,
    with those fields: a distinct count of a plain field, `count(x)`, needs x
    (Publisher stores one row per x and counts them; #2140), and arithmetic
    over such counts and sums needs the union. None for a measure that stays
    out of reach (an average, a distinct count of an expression)."""
    if not repo or not repo.is_dir():
        return {}
    text = "\n".join(f.read_text() for f in config.malloy_files(repo))
    return needs_of({n: e.split("\n")[0] for n, e in measure_defs(text).items()})


def needs_of(defs: dict[str, str]) -> dict[str, set[str] | None]:
    """distinct_needs over one set of definitions, name -> expression."""
    out: dict[str, set[str] | None] = {}

    def needs(name: str, seen: frozenset[str] = frozenset()) -> set[str] | None:
        if name in out:
            return out[name]
        expr = defs.get(name, "")
        hit = DISTINCT_OF_FIELD.match(expr)
        if hit:
            got: set[str] | None = {hit.group(1)}
        elif any(rx.search(expr) for rx, _ in NOT_MERGEABLE):
            got = None
        else:
            got = set()
            for other in re.findall(r"[A-Za-z_]\w*", expr):
                if other in defs and other != name and other not in seen:
                    inner = needs(other, seen | {name})
                    if inner is None:
                        got = None
                        break
                    got |= inner
        out[name] = got
        return got

    for n in defs:
        needs(n)
    return out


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
    text = "\n".join(f.read_text() for f in config.malloy_files(repo))
    # Keyed by name across every source, two sources may define one name
    # differently (a distinct count on the raw table, count() on a table one
    # row per thing counted). Every definition is kept, and the name reads as
    # one a rollup cannot hold if any of them cannot be added up. A query
    # whose source is known reads source_measure_kinds instead.
    return kinds_of(measure_defs(text))


def kinds_of(defs: dict[str, str]) -> dict[str, str | None]:
    """measure_kinds over one set of definitions, name -> expression."""
    kinds: dict[str, str | None] = {}
    guarded = lookups.read(defs)        # `count(x)` in a guard counts no distinct values (lookups.py)

    def kind(name: str, seen: frozenset[str] = frozenset()) -> str | None:
        if name in kinds:
            return kinds[name]
        expr = defs.get(name, "")
        why = lookups.WHY if name in guarded else next((w for rx, w in NOT_MERGEABLE if rx.search(expr)), None)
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


SOURCE_DEF = re.compile(r"\bsource:\s*(\w+)\s+is\s+(\w+)?")
SOURCE_HEAD = re.compile(r"\bsource:\s*(\w+)\s+is\s+(\w+)?(\s*->)?")


def source_measure_defs(repo: pathlib.Path | None) -> dict[str, dict[str, str]]:
    """Each source's measures, name -> expression: the ones it declares, over
    the ones of the source it extends (`source: s is p extend {...}`). A
    measure block belongs to the source declared last before it in its file.
    A source built from a query (`p -> {...}`) starts empty: it has the
    query's fields, not p's measures."""
    if not repo or not repo.is_dir():
        return {}
    own: dict[str, dict[str, str]] = {}
    parent: dict[str, str] = {}
    for f in config.malloy_files(repo):
        text = re.sub(r"//[^\n]*", "", f.read_text())
        heads = list(SOURCE_HEAD.finditer(text))
        for i, h in enumerate(heads):
            name = h.group(1)
            if h.group(2) and h.group(2) != name and not h.group(3) and text[h.end():h.end() + 1] != ".":
                parent[name] = h.group(2)
            end = heads[i + 1].start() if i + 1 < len(heads) else len(text)
            own.setdefault(name, {}).update(measure_defs(text[h.end():end]))
    out: dict[str, dict[str, str]] = {}

    def resolve(name: str, seen: frozenset[str] = frozenset()) -> dict[str, str]:
        if name in out:
            return out[name]
        base = (resolve(parent[name], seen | {name})
                if name in parent and parent[name] in own and parent[name] not in seen else {})
        out[name] = {**base, **own.get(name, {})}
        return out[name]

    for n in own:
        resolve(n)
    return out


def source_measure_kinds(repo: pathlib.Path | None) -> dict[str, dict[str, str | None]]:
    """measure_kinds for each source, from its own measures (source_measure_defs)."""
    return {s: kinds_of(d) for s, d in source_measure_defs(repo).items()}


def source_distinct_needs(repo: pathlib.Path | None) -> dict[str, dict[str, set[str] | None]]:
    """distinct_needs for each source, from its own measures."""
    return {s: needs_of({n: e.split("\n")[0] for n, e in d.items()})
            for s, d in source_measure_defs(repo).items()}
# The retired spellings (`#(preaggregate)`, `#@ preaggregate`) fail the load, so they declare nothing.
ROLLUP_TAGS = ("#(rollup)",)
GRAIN = re.compile(r"""grain\s*=\s*(?:\[([^\]]*)\]|"([^"]*)"|'([^']*)')""")


# A string, a bracket, a property's keyword, a name before `is`, or a quoted name.
_LIST_PART = re.compile(r'''(?P<str>""".*?"""|"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*')|(?P<open>[({\[])|(?P<close>[)}\]])'''
                        r"|(?P<key>\b[a-z_]+)\s*:(?!:)|(?P<name>`[^`\n]+`|\b\w+)(?=\s+is\b)|(?P<quoted>`[^`\n]+`)", re.S)


def one_per_source(code: str) -> str:
    """Model code (rules.code_only) with `source:` before each source of a list, and no backticks round a name (a
    character no plain name has reads `_`), so one pattern reads every source. Its lines are the text's own."""
    depth, key, first = 0, "", True

    def part(m: re.Match) -> str:
        nonlocal depth, key, first
        kind, text = m.lastgroup, m.group(0)
        if kind == "open":
            depth += 1
        elif kind == "close":
            depth = max(0, depth - 1)
        elif kind == "key" and not depth:
            key, first = m["key"], True
        elif kind in ("name", "quoted"):
            text = re.sub(r"\W", "_", text.strip("`"))
            if kind == "name" and not depth:
                text, first = (text if first or key != "source" else f"source: {text}"), False
        return text
    return _LIST_PART.sub(part, code)


def source_at(text: str, line: int) -> str | None:
    """The source declared last before 1-based `line` in a model's text."""
    found = SOURCE_DEF.findall(plain_names(one_per_source(rules.code_only("\n".join(text.splitlines()[:line])))))
    return found[-1][0] if found else None


def declared_tables(repo: pathlib.Path | None) -> dict[str, Any]:
    """The tables the model already declares, read from its tags:
    `materialized` (source -> its `storage=` destination, or "" for the
    source's own warehouse) for `#(materialize)` and `#@ persist`, and
    `rollups`, each (source, sorted grain) of a `#(rollup)`, in its line,
    bracket or block spelling, and `extracts`,
    each source with an `#(extract)`. Locally nothing is built, so a replay
    never shows these served; they are not proposed again, and a confirm
    replay over their built tables measures their effect."""
    out: dict[str, Any] = {"materialized": {}, "rollups": [], "extracts": [], "results": []}
    if not repo or not repo.is_dir():
        return out
    for f in config.malloy_files(repo):
        text = f.read_text()
        for a in rules.table_annotations(text):
            if a["on"] == "source" and a["tag"] in ("#(materialize)", "#@ persist"):
                st = re.search(r"""storage\s*=\s*["']?([\w.-]+)""", a["tags"])
                out["materialized"][a["name"]] = st.group(1) if st else ""
            if a["on"] in ("view", "query") and a["tag"] in ("#(materialize)", "#@ persist"):
                # A stored result the model already declares: `view:<source>.<name>`
                # or `query:<name>`, never proposed again.
                key = (f"view:{source_at(text, a['line'])}.{a['name']}" if a["on"] == "view"
                       else f"query:{a['name']}")
                if key not in out["results"]:
                    out["results"].append(key)
            if a["on"] == "source" and a["tag"] == "#(extract)" and a["name"] not in out["extracts"]:
                out["extracts"].append(a["name"])
            grain = GRAIN.search(a["payload"]) if a["tag"] in ROLLUP_TAGS else None
            src = source_at(text, a["line"]) if grain else None
            if grain and src:
                cols = sorted(x.strip().strip("'\"") for x in
                              (grain.group(1) or grain.group(2) or grain.group(3) or "").split(",")
                              if x.strip())
                if (src, tuple(cols)) not in out["rollups"]:
                    out["rollups"].append((src, tuple(cols)))
    return out


NAMED_DEF = re.compile(r"^[ \t]*(view|query)\s*:\s*([A-Za-z_]\w*)\s+is\b", re.M)
NESTS = re.compile(r"\bnest\s*:")
READS_GIVEN = re.compile(r"\$[A-Za-z_]")
GATE_TAG = re.compile(r"#[(\[{<](access_filter|authorize)[)\]}>]")


def groups_by_nothing(body: str) -> bool:
    """Whether this query or view aggregates and has no `group_by:` in its last stage, read from its code. Publisher
    answers one live even once its table is built: grouping an empty table again would still give a row
    (view_variants.ts, regroupRefusal). A stage that names or refines a view cannot be read here: False."""
    depth, top = 0, []
    for m in re.finditer(r"""(\"{3}.*?\"{3}|'(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*"|`[^`\n]*`)|->|[{}]|[^{}'"`-]+|-""", body, re.S):
        w = "''" if m.group(1) else m.group(0)  # what a quoted text says is no code
        if w == "}":
            depth -= 1
        if w == "->" and depth == 0:
            top = []
        elif depth == 0 and "+" in w:
            return False
        elif depth == 1:
            top.append(w)
        if w == "{":
            depth += 1
    last = " ".join(top)
    return bool(re.search(r"\baggregate\s*:", last)) and not re.search(r"\b(?:group_by|nest)\s*:", last)


ONE_ROW_FIX = ("write it as a source of one row and store that: `#(materialize)` over `source: <name> is <base> -> { "
               "aggregate: ... }`, and have the caller select from <name>")
ONE_ROW_WHY = f"it aggregates with no group_by, so Publisher builds its table and never reads it. Fix: {ONE_ROW_FIX}"


def statement_end(text: str, at: int) -> int:
    """Where the Malloy statement that starts at `at` ends: past its last
    closing brace, following `->` and `+` onto the next stage."""
    i, depth, n = at, 0, len(text)
    while i < n:
        c = text[i]
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                rest = text[i + 1:].lstrip()
                if not rest.startswith(("->", "+", "{")):
                    return i + 1
        elif c == "\n" and depth == 0 and i > at:
            rest = text[i + 1:].lstrip()
            # A one-line definition with no braces (`query: q is s -> v`).
            if not rest.startswith(("->", "+", "{")) and "{" not in text[at:i]:
                return i
        i += 1
    return n


def model_definitions(repo: pathlib.Path | None) -> dict[str, dict[str, dict[str, Any]]]:
    """The model's named views and queries, read from its .malloy files:
    `views` by `<source>.<name>` and `queries` by name, each with its `file`
    and 1-based `line`, whether its result `nests` (a `nest:` anywhere in its
    body, which Publisher refuses to store: nested_result), whether it
    `reads_given` (a `$NAME`: reads_given), and for a query its `source`
    (the first name after `is`). An estimate from the text: the dry run is
    Publisher's own word."""
    out: dict[str, dict[str, dict[str, Any]]] = {"views": {}, "queries": {}}
    if not repo or not repo.is_dir():
        return out
    for f in config.malloy_files(repo):
        raw = f.read_text()
        text = plain_names(rules.code_only(raw))
        for m in NAMED_DEF.finditer(text):
            body = text[m.end():statement_end(text, m.end())]
            line = text.count("\n", 0, m.start()) + 1
            d = {"file": f.relative_to(repo).as_posix(), "line": line, "name": m.group(2),
                 "nests": bool(NESTS.search(body)), "reads_given": bool(READS_GIVEN.search(body)),
                 "one_row": groups_by_nothing(body)}
            if m.group(1) == "view":
                src = source_at(raw, line)
                if src:
                    out["views"][f"{src}.{m.group(2)}"] = {**d, "source": src}
            else:
                head = re.match(r"\s*\(?\s*([A-Za-z_]\w*)", body)
                out["queries"][m.group(2)] = {**d, "source": head.group(1) if head else None}
    return out


GATED_NAME = re.compile(r"\s*(?:(?:public|internal|private)\s+)?source:\s*(\w+)\s+is\b")
GATE_HERE = "source: gate__here is x\n"     # stands where a gate is written, to read what is declared next
JOIN_TARGET = re.compile(r"\bjoin_(?:one|many|cross):\s*(\w+)(\s+is\b\s*\(?\s*(?:(\w+)(\s*\.)?)?)?")
IMPORT = re.compile(r"""^\s*import\s+(?:\{([^}]*)\}\s*from\s+)?["']([^"']+)["']""", re.M)

# A source as the files declare it: the file, and its name there. Two files may each declare one of the same name.
Declared = tuple[str, str]


def own_gates(raw: str) -> dict[str, list[tuple[str, str]]]:
    """Each source of one file's text with a gate written on it (`access_filter`, `authorize`) and the gate's
    expression, in its order."""
    own: dict[str, list[tuple[str, str]]] = {}
    lines = raw.splitlines()
    for i, l in enumerate(lines):
        g = GATE_TAG.match(l.strip())
        if not g:
            continue
        # On the source the code after it declares, else the one it sits in.
        before = rules.code_only("\n".join(lines[:i]))
        listed = one_per_source(before + "\n" + GATE_HERE + rules.code_only("\n".join(lines[i + 1:])))
        hit = GATED_NAME.match(listed.partition(GATE_HERE)[2])
        src = hit.group(1) if hit else source_at(raw, i + 1)
        if src:
            own.setdefault(src, []).append((g.group(1), l.strip()[g.end():].strip()))
    return own


GATE_WORDS = ("in", "and", "or", "not", "is", "null", "true", "false")


def gate_reads(exprs: list[str]) -> list[str]:
    """The fields these gate expressions read: their names, less the givens, the literals and the operators."""
    text = " ".join(e[1:-1] if e[:1] == e[-1:] == '"' else e for e in exprs)
    names = re.findall(r"(?<![\w$.])[A-Za-z_][\w.]*(?!\s*\()", re.sub(r"'[^']*'|\$\w+", " ", text))
    return sorted({n for n in names if n not in GATE_WORDS})


def gate_fields(repo: pathlib.Path | None) -> dict[str, list[str]]:
    """The fields each source's own gate reads: a rollup on it must keep them in its grain, or none is built."""
    out: dict[str, set[str]] = {}
    for (_, name), d in declared_sources(repo).items():
        out.setdefault(name, set()).update(d["gate_fields"])
    return {n: sorted(f) for n, f in out.items() if f}


def declared_sources(repo: pathlib.Path | None) -> dict[Declared, dict[str, Any]]:
    """Every source of the package by file and name: its `parent` and the sources it `joins`, each as declared,
    the `gates` written on it, and whether its own text `reads_given`. A name is read as Malloy reads it: in its own
    file, then in the files that one imports. An inline table (`join_one: customers is conn.table('c')`) is
    no source, whatever its alias. Read from the text, so an estimate."""
    if not repo or not repo.is_dir():
        return {}
    out: dict[Declared, dict[str, Any]] = {}
    imports: dict[str, list[tuple[str, dict[str, str] | None]]] = {}
    for f in config.malloy_files(repo):
        file, raw = f.relative_to(repo).as_posix(), f.read_text()
        text = one_per_source(rules.code_only(raw))
        gates = own_gates(raw)
        imports[file] = []
        for m in IMPORT.finditer(text):
            named = None
            if m.group(1) is not None:      # `import { a, b is c } from`: only these, by their names here
                pairs = [n.split() for n in m.group(1).split(",") if n.strip()]
                named = {p[0]: p[-1] for p in pairs}
            imports[file].append((posixpath.normpath(posixpath.join(posixpath.dirname(file), m.group(2))), named))
        heads = list(SOURCE_FROM.finditer(text))
        for i, h in enumerate(heads):
            seg = text[h.end():heads[i + 1].start() if i + 1 < len(heads) else len(text)]
            joins = [m.group(1) if not m.group(2) else m.group(3) for m in JOIN_TARGET.finditer(seg)
                     if not m.group(4)]
            out[(file, h.group(1))] = {"parent": None if h.group(3) else h.group(2), "joins": joins,
                                       "gates": [g for g, _ in gates.get(h.group(1), [])],
                                       "gate_fields": gate_reads([e for _, e in gates.get(h.group(1), [])]),
                                       "reads_given": bool(READS_GIVEN.search(seg))}

    def find(file: str, name: str | None, seen: frozenset[str] = frozenset()) -> Declared | None:
        if not name or file in seen:
            return None
        if (file, name) in out:
            return file, name
        for to, named in imports.get(file, []):
            there = name if named is None else named.get(name)
            hit = find(to, there, seen | {file})
            if hit:
                return hit
        return None

    for (file, name), d in out.items():
        up = find(file, d["parent"])
        d["parent"] = up if up != (file, name) else None
        d["joins"] = sorted({j for j in (find(file, x) for x in d["joins"]) if j and j != (file, name)})
    return out


def by_name(why: dict[Declared, str], sources: dict[Declared, dict[str, Any]]) -> dict[str, str]:
    """`why` by the source's name alone, which is how a replay names it. Where files share a name, a reason
    stands only when every source of that name has one: a table is never ruled out for another file's source."""
    names: dict[str, list[str | None]] = {}
    for s in sources:
        names.setdefault(s[1], []).append(why.get(s))
    return {n: got[0] for n, got in names.items() if all(got)}


def gate_refusals(repo: pathlib.Path | None) -> dict[str, dict[str, str]]:
    """The sources Publisher refuses a table over for a gate, with why, by form. Read from the text, so an
    estimate.

    - `extract`: the copied query passes through a gated source: the one it derives from, that one's own
      chain, or a source any of them joins (docs/extracts.md, "Caller-independent queries"). The source's
      own gate and its own joins are outside the copied query, so they refuse nothing.
    - `stored` (`#(materialize)`, `#(rollup)`): a row filter it inherits from a source it extends or derives
      from, or any gate on a source it or one of those joins (docs/materialization.md; server
      materialization_eligibility.ts). A lock it inherits and its own gate are kept on every read.

    `gates` has, by form, the fields the gate reads for each, and whether the source only inherits it (no join brings one).
    """
    sources = declared_sources(repo)

    def gates(s: Declared) -> list[str]:
        return sources[s]["gates"]

    def chain(s: Declared | None) -> list[Declared]:
        out: list[Declared] = []
        while s and s not in out:
            out.append(s)
            s = sources[s]["parent"]
        return out

    def joined(s: Declared, seen: frozenset[Declared] = frozenset()) -> Declared | None:
        """The first gated source reached through a join of `s` or of its chain, at any depth."""
        for up in chain(s):
            for j in sources[up]["joins"]:
                if j in seen or j == s:
                    continue
                hit = next((x for x in chain(j) if gates(x)), None) or joined(j, seen | {s, j})
                if hit:
                    return hit
        return None

    def said(gate: Declared) -> str:
        return f"{gate[1]}, which has #({gates(gate)[0]})"

    extract: dict[Declared, str] = {}
    stored: dict[Declared, str] = {}
    reads: dict[str, dict[Declared, Any]] = {"extract": {}, "stored": {}}
    for s in sources:
        up = chain(s)[1:]
        gate = next((x for x in up if gates(x)), None)
        row_filter = next((x for x in up if "access_filter" in gates(x)), None)
        via, above = joined(s), joined(up[0]) if up else None
        if gate:
            extract[s] = f"its query reads {said(gate)}"
        elif above:
            extract[s] = f"its query reads {up[0][1]}, which joins {said(above)}"
        if row_filter:
            stored[s] = f"it inherits the row filter of {row_filter[1]}" + (f", and it joins {said(via)}" if via else "")
        elif via:
            stored[s] = f"it joins {said(via)}"
        for form, hit, other in (("extract", gate, above), ("stored", row_filter, via)):
            of = [*(x for x in up if hit and gates(x)), *([other] if other else [])]
            reads[form][s] = (sorted({f for x in of for f in sources[x]["gate_fields"]}), not other) if of else None
    return {"extract": by_name(extract, sources), "stored": by_name(stored, sources),
            "gates": {form: by_name(got, sources) for form, got in reads.items()}}


GATE_SHAPE = {
    "stored": "a table is allowed over a source that reads its database table directly, joins no gated source, and "
              "declares the same gate itself",
    "extract": "an extract is allowed on a source whose copied query reads the database table directly, and that "
               "declares the same gate itself, on the source or in its `extend`, outside the copied `-> { ... }` part"}


def gate_lines(refused: dict[str, dict[str, str]], stored: list[str], extract: list[str]) -> list[str]:
    """What the access gates refuse of these sources (gate_refusals), as the model is written now, and once per
    form the shape Publisher allows (docs/materialization.md, "Gated sources"; docs/extracts.md, "Gates on an
    extract's source")."""
    out = [f"as the model is written, no table on {s}: {refused['stored'][s]}, so Publisher builds none over it"
           for s in stored if s in refused["stored"]]
    out += [f"as the model is written, no extract of {s}: {refused['extract'][s]}, and an extract is built for no "
            f"caller, so Publisher fails the package's load (extract-caller-dependent)"
            for s in extract if s in refused["extract"]]
    out += [f"the gate on {s} reads {', '.join(refused['gates'][f][s][0]) or 'no field'}"
            for f, names in (("stored", stored), ("extract", extract)) for s in names if s in refused[f]]
    forms = [f for f, names in (("stored", stored), ("extract", extract)) if set(names) & set(refused[f])]
    return out + [f"what would change it: {GATE_SHAPE[f]}. That changes the model, and a gate left out or changed "
                  f"shows rows to the wrong people: propose it for a person to approve" for f in forms]


def gated_sources(repo: pathlib.Path | None) -> dict[str, str]:
    """Each source Publisher never stores a view or query result over, with
    why: one with a row-level gate (`#(access_filter)`, `#(authorize)`) or a
    `where:` that reads a given (`$NAME`), one that extends or is built from
    such a source, and one that joins one (persisted_view_compile.ts: "a
    persisted query is never built over a gated source"). Read from the
    model's text, so an estimate."""
    sources = declared_sources(repo)
    out = {s: f"a row-level gate (#({d['gates'][0]}))" if d["gates"] else "a given it reads ($NAME)"
           for s, d in sources.items() if d["gates"] or d["reads_given"]}
    changed = True
    while changed:
        changed = False
        for s, d in sources.items():
            if s in out:
                continue
            j = next((x for x in d["joins"] if x in out), None)
            if d["parent"] in out:
                out[s], changed = f"it derives from {d['parent'][1]}, which has {out[d['parent']]}", True
            elif j:
                out[s], changed = f"it joins {j[1]}, which has {out[j]}", True
    return by_name(out, sources)


def model_text(repo: pathlib.Path | None) -> str:
    """Every .malloy file of a package, as one text, for rules.check_annotations."""
    if not repo or not repo.is_dir():
        return ""
    return "\n".join(f.read_text() for f in config.malloy_files(repo))


def model_extends(repo: pathlib.Path | None) -> dict[str, str]:
    """Each source the package declares on another source (`source: s is
    p extend {...}`), and that parent. Read from the .malloy files."""
    if not repo or not repo.is_dir():
        return {}
    text = "\n".join(rules.code_only(f.read_text()) for f in config.malloy_files(repo))
    return {m.group(1): m.group(2) for m in SOURCE_DEF.finditer(text)
            if m.group(2) and m.group(2) != m.group(1) and not text[m.end():m.end() + 1] == "."}


# `source: s is p extend {...}`, `source: s is (p -> {...})`, `source: s is
# p -> {...}`: the source and the one it derives from (a connection's
# `duckdb.table(...)` is not one).
SOURCE_FROM = re.compile(r"\bsource:\s*(\w+)\s+is\s+\(?\s*(\w+)\b(\s*\.)?")


# A `where:` condition as written: to the next property of its block (`measure:`), or the block's end.
_CONDITION = re.compile(r"""(?:"[^"]*"|'[^']*'|\{[^{}]*\}|(?!\b[a-z_]+\s*:(?!:))[^{}])*""")


def source_filters(repo: pathlib.Path | None) -> dict[str, dict[str, Any]]:
    """Each source the package declares: the source it derives from and how
    (`by`: `extend`, or `query` for `p -> {...}`), the file that declares it (relative
    to the package) and whether its own definition declares a `where:` at
    its top level (in its `extend {...}`, or in the query that defines it;
    a filtered measure's or a view's `where:` is nested deeper and does not
    count), and those conditions as written (`filters`). Read from the .malloy files, so an estimate."""
    if not repo or not repo.is_dir():
        return {}
    out: dict[str, dict[str, Any]] = {}
    for f in config.malloy_files(repo):
        text = rules.code_only(f.read_text())
        heads = list(SOURCE_FROM.finditer(text))
        for i, h in enumerate(heads):
            seg = text[h.end():heads[i + 1].start() if i + 1 < len(heads) else len(text)]
            depth, where = 0, False
            filters: list[str] = []
            for tok in re.finditer(r"[{}]|\bwhere\s*:", seg):
                if tok.group(0) == "{":
                    depth += 1
                elif tok.group(0) == "}":
                    depth -= 1
                elif depth == 1:
                    where = True
                    filters.append(" ".join(_CONDITION.match(seg, tok.end()).group(0).split()).rstrip(" ,;"))
            parent = h.group(2) if h.group(2) != h.group(1) and not h.group(3) else None
            # `by`: a query over the parent (`p -> {...}`) holds what that query returns; `extend` holds
            # every field of the parent.
            by = ("query" if re.match(r"\s*->", seg) else "extend") if parent else None
            out.setdefault(h.group(1), {"parent": parent, "file": f.relative_to(repo).as_posix(),
                                        "where": where, "filters": filters, "by": by})
    return out


def model_imports(repo: pathlib.Path | None, model_path: str | None) -> set[str] | None:
    """The files `model_path` imports directly, relative to the package; None
    when the file cannot be read."""
    if not repo or not model_path:
        return None
    f = repo / model_path
    try:
        text = rules.code_only(f.read_text())
    except OSError:
        return None
    out = set()
    for m in IMPORT.finditer(text):
        try:
            out.add((f.parent / m.group(2)).resolve().relative_to(repo.resolve()).as_posix())
        except ValueError:
            out.add(m.group(2))
    return out


def inherited_filter(source: str, obj: dict[str, Any]) -> tuple[str, str] | None:
    """The first source up `source`'s derivation chain (not `source` itself)
    whose definition declares a `where:` in a file that is not the target
    model (set.json targetModelPath) and that it does not import directly,
    with that file. Publisher then refuses every query the rollup answers,
    403 INHERITED_FILTER_UNVERIFIED (#2388), while the dry run says it
    serves; an `import` of that file in the target model is the fix."""
    defs = obj.get("source_filters") or {}
    imports, target = obj.get("target_imports"), obj.get("target_model")
    if imports is None or not target:
        return None
    parent, seen = (defs.get(source) or {}).get("parent"), {source}
    while parent and parent not in seen and parent in defs:
        d = defs[parent]
        if d["where"] and d["file"] != target and d["file"] not in imports:
            return parent, d["file"]
        seen.add(parent)
        parent = d.get("parent")
    return None


def edit_tables(before: dict[str, str], after: dict[str, str]) -> dict[str, list[tuple]]:
    """The rollups and stored results two sets of model files (file -> text) declare: those in `before`, those the
    edit `added` or changed, and those `gone` from it, as they were. Each is (kind, source, name, grain, its tags); the source is None where it is not known."""
    def read(files: dict[str, str]) -> collections.Counter:
        out: collections.Counter = collections.Counter()
        for text in files.values():
            for a in rules.table_annotations(text):
                kind = "rollup" if a["tag"] in ROLLUP_TAGS else "answer" if a["on"] in ("view", "query") else None
                if kind:
                    g = GRAIN.search(a["payload"])
                    grain = tuple(sorted(x.strip().strip("'\"") for x in next(filter(None, g.groups()), "").split(",")
                                         if x.strip())) if g else ()
                    out[kind, None if a["on"] == "query" else source_at(text, a["line"]), a["name"], grain,
                        f"{a['tag']} {' '.join(a['tags'].split())}"] += 1
        return out
    was, now = read(before), read(after)
    return {"before": list(was), "added": list(now - was), "gone": list(was - now)}


def was_there(t: dict[str, Any], obj: dict[str, Any]) -> bool | None:
    """Whether the model had this dry-run table before the edit, as it is now (edit_tables). None when it had it on
    the same measure, view or query, and the edit changed it."""
    edit = obj.get("edit_tables")
    if edit is None or t.get("tier") != "dry-run":
        return False
    defs, chain, at = obj.get("source_filters") or {}, {None}, t["source"]
    while at and at not in chain:
        chain.add(at)
        at = (defs.get(at) or {}).get("parent")
    # A rollup is told by its grain, a stored result by its name.
    mine = {w: [d for d in edit[w] if d[0] == t["kind"] and d[1] in chain] for w in edit}
    same = lambda d: d[3] == tuple(sorted(t.get("grain") or [])) if t["kind"] == "rollup" else d[2] == t.get("view")  # noqa: E731
    new = [d for d in mine["added"] if same(d)]
    if not mine["added"] or any(map(same, mine["before"])) and not new:
        return True
    return None if any(d[1:3] == g[1:3] for d in new for g in mine["gone"]) else False


def predicted_refusals(tables: list[dict[str, Any]], obj: dict[str, Any]) -> None:
    """The refusals the model's text already shows, marked on each table as
    `predicted_refusals` (code and why), before any dry run:

    - upstream_table_unusable (extract_reader_stored for an `#(extract)`
      parent): a stored copy of an extension of a `storage=` or extracted
      source cannot be built over its parent, so it is refused (the table is
      marked refused and serves nothing). The parent is any source up the
      extends chain. A parent this option extracts refuses it too; score()
      applies that one per option (extract_readers);
    - cross_connection_join: a query that joins from a stored source to one
      that is not stored runs live; the table still serves its other
      queries;
    - inherited_filter_unverified: a rollup on a source that inherits a
      `where:` from a file the target model does not import directly
      (inherited_filter). Only a prediction until Publisher #2388 ships, so
      the table is not marked refused; the line names the import to add. In
      a package with an access gate the import is a person's to write, so a
      table the edit adds is marked refused there. One that `was_there` may
      serve another model file, and stays."""
    declared = (obj.get("declared") or {}).get("materialized") or {}
    joins = obj.get("joins") or {}
    stored = set(declared) | {t["source"] for t in tables if t.get("kind") == "materialized"}
    for t in tables:
        # A rollup and a stored result (a view, a named query) alike: on
        # FeederWatch a stored `observations -> {...}` was refused 403 the
        # same way as the rollup until the base's file was imported.
        hit = (inherited_filter(t["source"], obj)
               if t.get("kind") in ("rollup", "answer") else None)
        if hit:
            base, file = hit
            what = "a rollup" if t.get("kind") == "rollup" else "a stored result"
            line = f"`import \"{file}\"` in {obj['target_model']}"
            there = was_there(t, obj) if obj.get("gated_package") else False
            stays = bool(there)
            todo = (f"This was already here, so leave it as it is; a person should add {line}" if stays else
                    f"This was already here and the edit changed it. The package has an access gate, so put it back as it "
                    f"was, and suggest the change and {line} together for a person to write" if there is None else
                    f"The package has an access gate, so leave this table out, and suggest it and {line} together for a "
                    f"person to write" if obj.get("gated_package") else f"Add {line}")
            if obj.get("gated_package") and not stays:
                t["verdict"] = "refused"
                t["verdict_message"] = f"predicted refusal (inherited_filter_unverified): {todo}"
            t.setdefault("predicted_refusals", []).append({
                "code": "inherited_filter_unverified",
                "why": (f"{what} on {t['source']} inherits the where: of {base}, declared in {file}, "
                        f"which {obj['target_model']} does not import; Publisher answers its "
                        f"queries 403 INHERITED_FILTER_UNVERIFIED (#2388). {todo}"),
                "fix": f'import "{file}"', "in": obj["target_model"], "stays": stays})
        if t.get("kind") != "materialized":
            continue
        notes = []
        parent = stored_upstream(t["source"], [], obj)
        if parent:
            code = upstream_code(parent, obj)
            notes.append((code, f"{t['source']} extends {parent}, "
                                + ("a storage= source" if code == "upstream_table_unusable"
                                   else "an extracted source")
                                + ", and a build over its parent's table is refused"))
            t["verdict"], t["verdict_message"] = "refused", f"predicted refusal ({code}): {notes[-1][1]}"
        live_joins = sorted(j for j in joins.get(t["source"], set()) if j not in stored)
        if live_joins:
            notes.append(("cross_connection_join",
                          f"a query on {t['source']} that joins {', '.join(live_joins)} runs live while "
                          f"{'it is' if len(live_joins) == 1 else 'they are'} not stored"))
        over = sorted(readers_of(t["source"], tables, obj))
        if over:
            notes.append(("upstream_table_unusable",
                          f"storing {t['source']} may stop {', '.join(over)}: Publisher then builds "
                          f"{'it' if len(over) == 1 else 'each'} over the table of {t['source']}, and refuses it when "
                          f"it reads something that table does not hold, such as a measure of {t['source']}. The dry "
                          f"run says which"))
        if notes:
            t["predicted_refusals"] = [{"code": c, "why": w} for c, w in notes]


def readers_of(source: str, tables: list[dict[str, Any]], obj: dict[str, Any]) -> set[str]:
    """The stored results and rollups, the model's own and these tables', over a source that joins `source`."""
    joins, declared = obj.get("joins") or {}, obj.get("declared") or {}
    queries = (obj.get("model_definitions") or {}).get("queries") or {}
    over = [(table_name(t), t.get("source")) for t in tables if t.get("kind") in ("rollup", "answer")]
    for key in declared.get("results") or []:
        kind, _, name = key.partition(":")
        over.append((f"the stored {kind} {name}", name.partition(".")[0] if kind == "view"
                     else (queries.get(name) or {}).get("source")))
    over += [(f"the rollup of {s} by {', '.join(cols)}", s) for s, cols in declared.get("rollups") or []]
    return {name for name, s in over if source in joins.get(s, set())}


def stored_upstream(source: str, tables: list[dict[str, Any]], obj: dict[str, Any]) -> str | None:
    """The first source up `source`'s extends chain that is read from an
    extract: the model declares an `#(extract)` (`storage=` is retired and
    fails the load, so only an older snapshot carries one), or `tables` (one option's) extracts it. None
    when no ancestor is. A stored table of `source` would read that extract,
    and Publisher refuses it: upstream_table_unusable for a declared
    storage parent, extract_reader_stored otherwise."""
    declared = (obj.get("declared") or {}).get("materialized") or {}
    extends = obj.get("extends") or {}
    in_lake = ({s for s, dest in declared.items() if dest} | extracted_sources(obj)
               | {t["source"] for t in tables if t.get("kind") == extracts.KIND})
    parent, seen = extends.get(source), {source}
    while parent and parent not in seen:
        if parent in in_lake:
            return parent
        seen.add(parent)
        parent = extends.get(parent)
    return None


def model_joins(repo: pathlib.Path | None) -> dict[str, set[str]]:
    """Each source the package declares, and the sources it joins, its own
    and those of the source it extends. Read from the .malloy files, so it is
    an estimate; the dry run is the router's own word."""
    if not repo or not repo.is_dir():
        return {}
    # Comments and #(doc) text are not code: a join named in them is not one.
    text = "\n".join(rules.code_only(f.read_text()) for f in config.malloy_files(repo))
    starts = [(m.start(), m.group(1), m.group(2)) for m in SOURCE_DEF.finditer(text)]
    own: dict[str, set[str]] = {}
    base: dict[str, str | None] = {}
    for i, (at, name, parent) in enumerate(starts):
        end = starts[i + 1][0] if i + 1 < len(starts) else len(text)
        seg = text[at:end]
        # `join_one: u is users` joins users; `join_one: users is bq.table(...)`
        # joins an inline table, named here by its alias, never by the
        # connection; `join_one: users on ...` joins users.
        own[name] = {(m.group(2) if m.group(2) and seg[m.end():m.end() + 1] != "." else m.group(1))
                     for m in JOIN_ALIAS.finditer(seg)}
        base[name] = parent

    def joins(name: str, seen: frozenset[str] = frozenset()) -> set[str]:
        got = set(own.get(name, set()))
        parent = base.get(name)
        if parent in own and parent not in seen:
            got |= joins(parent, seen | {name})
        return got
    return {n: joins(n) for n in own}


JOIN_ALIAS = re.compile(r"\bjoin_(?:one|many|cross):\s*(\w+)(?:\s+is\s+(\w+))?")


def join_aliases(repo: pathlib.Path | None) -> dict[str, dict[str, str]]:
    """Each source the package declares, and for each join it or the source it
    extends declares, the name a query writes (`users` in `users.name`) with
    the source that name reads. Read from the .malloy files, so an estimate."""
    if not repo or not repo.is_dir():
        return {}
    # Comments and #(doc) text are not code: a join named in them is not one.
    text = "\n".join(rules.code_only(f.read_text()) for f in config.malloy_files(repo))
    starts = [(m.start(), m.group(1), m.group(2)) for m in SOURCE_DEF.finditer(text)]
    own: dict[str, dict[str, str]] = {}
    base: dict[str, str | None] = {}
    for i, (at, name, parent) in enumerate(starts):
        end = starts[i + 1][0] if i + 1 < len(starts) else len(text)
        seg = text[at:end]
        # An inline table (`users is bq.table(...)`) is named by its alias.
        own[name] = {m.group(1): (m.group(2) if m.group(2) and seg[m.end():m.end() + 1] != "."
                                  else m.group(1))
                     for m in JOIN_ALIAS.finditer(seg)}
        base[name] = parent

    def aliases(name: str, seen: frozenset[str] = frozenset()) -> dict[str, str]:
        parent = base.get(name)
        got = aliases(parent, seen | {name}) if parent in own and parent not in seen else {}
        return {**got, **own.get(name, {})}
    return {n: aliases(n) for n in own}


def joined_sources(row: dict[str, Any], obj: dict[str, Any]) -> set[str]:
    """The sources this query reads through a join: the first name of each
    dotted field it groups, filters or measures by, as the model's joins
    name it. A name the model's text does not explain stands for itself."""
    shape = row.get("shape") or {}
    names = {f.split(".")[0] for f in [*dims(shape), *(shape.get("measures") or [])] if "." in f}
    known = (obj.get("join_aliases") or {}).get(shape.get("sourceName") or "", {})
    return {known.get(n, n) for n in names}


def upstream_code(parent: str, obj: dict[str, Any]) -> str:
    """The code Publisher refuses a stored table over `parent` with: a
    declared `storage=` parent is `upstream_table_unusable`; an extracted
    one, `extract_reader_stored`."""
    declared = (obj.get("declared") or {}).get("materialized") or {}
    return "upstream_table_unusable" if declared.get(parent) else "extract_reader_stored"


def extract_readers(tables: list[dict[str, Any]], obj: dict[str, Any]) -> list[tuple[dict[str, Any], str]]:
    """The warehouse tables this option cannot build, each with why: a
    rollup or a stored copy on a source the same option extracts, one whose
    source extends an extracted source, or one whose source joins one.
    Publisher refuses each (`extract_reader_stored`): an extract's refresh
    would not rebuild it (docs/extracts.md, Findings)."""
    extracted = {t["source"] for t in tables if t.get("kind") == extracts.KIND}
    if not extracted:
        return []
    joins = obj.get("joins") or {}
    out = []
    for t in tables:
        if t.get("kind") not in ("rollup", "materialized"):
            continue
        what = "a rollup" if t["kind"] == "rollup" else "a stored copy"
        if t["source"] in extracted:
            out.append((t, f"{what} on {t['source']} is refused while {t['source']} is extracted "
                           f"(extract_reader_stored)"))
            continue
        parent = stored_upstream(t["source"], tables, obj)
        if parent in extracted:
            out.append((t, f"{what} on {t['source']} is refused while this option extracts {parent}, "
                           f"which {t['source']} extends (extract_reader_stored)"))
            continue
        hit = sorted(joins.get(t["source"], set()) & extracted)
        if hit:
            out.append((t, f"{what} on {t['source']} is refused while {', '.join(hit)} (which "
                           f"{t['source']} joins) is extracted (extract_reader_stored)"))
    return out


def unmergeable(shape: dict[str, Any] | None, kinds: dict[str, str | None]) -> list[str]:
    """The query's measures a rollup cannot store, each with why."""
    out = []
    for m in (shape or {}).get("measures") or []:
        if "." not in m and kinds and m not in kinds:
            # Not a measure the model names: an aggregate written in the query
            # (`aggregate: biggest is bird_count.max()`), which no rollup holds.
            out.append(f"{m} is aggregated in the query, not a measure the model names")
            continue
        why = kinds.get(m.split(".")[-1]) if "." not in m else None
        if why:
            out.append(f"{m} is {why}")
    return out


# ------------------------------------------------------------------ coverage

def dims(shape: dict[str, Any] | None) -> set[str]:
    return set((shape or {}).get("groupedBy") or []) | set((shape or {}).get("filteredBy") or [])


def covers(table: dict[str, Any], row: dict[str, Any], **option: Any) -> tuple[bool, str | None]:
    """Would `table` answer this query? (yes, why not, as `CODE: words`).
    Diagnose's rule (speed_rules.table_miss), asked here: the router's
    rule for a rollup (same source, grain holds every grouped and filtered
    field, every measure stored and mergeable) and for a stored copy (any
    query on its source). `option` carries what only the option knows
    (unstored_joins, probe_gap, replay_refused)."""
    why = speed_rules.table_miss(table, row, stored_kinds=costmodel.STORED_KINDS,
                                    code_only=rules.code_only, **option)
    return why is None, why


def proposes(obj: dict[str, Any] | None) -> tuple[bool, bool]:
    """Which forms `[performance] serving` (`table_storage`) lets simulate
    propose: (warehouse tables, extracts). `warehouse` keeps every table in
    the source's own warehouse, so no extract. `lake` builds none there,
    so only extracts. `either` allows both. Unset (a hand-built objective)
    is the warehouse, as table_location reads it; `--extracts` adds extracts
    then. `storage=` is never proposed in any mode: it is retired."""
    mode = (obj or {}).get("table_storage")
    if mode == "lake":
        return False, True
    if mode == "either":
        return True, True
    return True, mode is None and bool((obj or {}).get("propose_extracts"))


def proposed_tables(rows: list[dict[str, Any]],
                    obj: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Tables worth trying, from the queries still answered live, in the
    forms `proposes` allows. In the warehouse, per source: a rollup at each
    query's own grain and at the lattice of grain clusters (lattice_grains:
    unions of two and three mergeable queries' grains), each holding the
    measures of the queries its grain covers, pruned by dominance and capped
    per source (prune_lattice); and a stored copy of the source
    (`#(materialize)`, no `storage=`). With `obj` (the model's
    joins), also a stored copy of each source a live query reads only through
    a join: a stored source answers such a query only when the joined source
    is stored too. In the lake: an extract of each source a live query
    reads (extracts.propose)."""
    live = [r for r in rows if rules.kind(r) == rules.LIVE
            and r.get("shape")]
    in_warehouse, as_extracts = proposes(obj)
    live_by_source = live if in_warehouse else []
    by_source: dict[str, list[dict[str, Any]]] = {}
    for r in live_by_source:
        by_source.setdefault(r["shape"]["sourceName"], []).append(r)
    out, seen = [], set()
    cut: dict[str, list[list[str]]] = {}
    refused = (obj or {}).get("gate_refusals") or {"extract": {}, "stored": {}}
    skipped: dict[str, list[str]] = {"stored": [], "extract": []}      # each source once, for the report
    if obj is not None:
        obj["gate_skips"] = []
    for src, rs in sorted(by_source.items()):
        if src in refused["stored"]:
            skipped["stored"].append(src)
            continue
        declared = (obj or {}).get("declared") or {}
        rollups = []
        for g, origin in lattice_grains(rs):
            key = (src, tuple(g))
            if key in seen or key in {(s_, tuple(g_)) for s_, g_ in declared.get("rollups") or []}:
                continue
            seen.add(key)
            measures = sorted({m for r in rs if dims(r["shape"]) | set(r.get("needs_grain") or []) <= set(g)
                               and not r.get("unmergeable")
                               for m in r["shape"].get("measures") or []
                               if rollup_measure(m, g, obj or {}, src)})
            if measures:
                rollups.append({"kind": "rollup", "source": src, "grain": g, "measures": measures,
                                "tier": "estimate", "lattice": origin})
        kept, dropped = prune_lattice(rollups, rs)
        out += kept
        if dropped:
            cut[src] = [t["grain"] for t in dropped]
        # A stored copy answers any query on its source, distinct counts
        # included. Its read time is not forecast before it is measured
        # (costmodel.read_forecast), so it wins only on a measured replay.
        if src not in (declared.get("materialized") or {}):
            out.append({"kind": "materialized", "source": src, "name": f"copy of {src}",
                        "grain": [], "measures": [], "tier": "estimate"})
    if obj is not None:
        obj["lattice_cut"] = cut
    declared = (obj or {}).get("declared") or {}
    also = {s for r in live_by_source for s in joined_sources(r, obj or {})}
    skipped["stored"] += sorted((also - set(by_source)) & set(refused["stored"]))
    if obj is not None:
        obj["gate_skips"] = gate_lines(refused, **skipped)
    for src in sorted(also - set(by_source) - set(refused["stored"]) - set(declared.get("materialized") or {})):
        out.append({"kind": "materialized", "source": src, "name": f"copy of {src}",
                    "grain": [], "measures": [], "tier": "estimate"})
    if not as_extracts:
        return out
    # An extract of each source a live query reads. Builds a day come from
    # freshness.window, which max_staleness_hours maps to.
    window = (obj or {}).get("max_staleness_hours")
    why = extract_skips(rows, live)
    if obj is not None:
        obj["extract_skips"] = why
    for t in extracts.propose(live, (obj or {}).get("extract_model") or extracts.read_model(None),
                              skip=extracted_sources(obj), why=why):
        if t["source"] in refused["extract"]:
            skipped["extract"].append(t["source"])
            continue
        t["freshness_window_hours"] = window
        t["annotation"] = extracts.annotation(t, window)
        out.append(t)
    if obj is not None:
        obj["gate_skips"] = gate_lines(refused, **skipped)
    return out


LATTICE_CAP = 12   # rollup candidates kept per source, after dominance


def mergeable(r: dict[str, Any]) -> bool:
    """A query a rollup answers by adding rows up: no measure it cannot
    merge, and no distinct count that needs a field in the grain
    (needs_grain). Only these widen a lattice union, so a counted field such
    as a checklist id (row grain) never does."""
    return not r.get("unmergeable") and not r.get("needs_grain")


def lattice_grains(rs: list[dict[str, Any]]) -> list[tuple[list[str], str]]:
    """The grains to try on one source, each with where it came from: each
    live query's own grain (`query`; with the fields its distinct counts
    need), then the union of every pair (`pair`) and triple (`triple`) of
    distinct grains of mergeable queries while it holds at most MAX_GRAIN
    fields. The union of every query's grain, as before, carried the fields
    of queries no coarse rollup serves and reached row grain."""
    own = [sorted(dims(r["shape"]) | set(r.get("needs_grain") or [])) for r in rs]
    out: list[tuple[list[str], str]] = []
    have: set[tuple[str, ...]] = set()
    for g in own:
        if tuple(g) not in have:
            have.add(tuple(g))
            out.append((g, "query"))
    pool = sorted({tuple(sorted(dims(r["shape"]))) for r in rs if mergeable(r)})
    for size, origin in ((2, "pair"), (3, "triple")):
        for combo in itertools.combinations(pool, size):
            u = tuple(sorted(set().union(*map(set, combo))))
            if len(u) <= MAX_GRAIN and u not in have:
                have.add(u)
                out.append((list(u), origin))
    return out


def prune_lattice(tables: list[dict[str, Any]],
                  rs: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """One source's rollup candidates, pruned before any is counted (each
    count is a query to the warehouse): each gets `covers`, the live queries
    its grain answers; one whose grain holds another candidate's and covers
    the same queries is dropped (it is dominated: larger, no more useful).
    Then at most LATTICE_CAP are kept, most weighted live time covered
    first, then fewest grain fields. A row's own `rank` stands in for its
    time when the caller gives one. Returns (kept, cut by the cap)."""
    same: dict[tuple[str, ...], list[frozenset[str]]] = {}  # the grains of the candidates covering each set
    for t in tables:
        t["covers"] = sorted(str(r["qid"]) for r in rs if covers(t, r)[0])
        same.setdefault(tuple(t["covers"]), []).append(frozenset(t["grain"]))
    # Only a candidate covering the same queries can dominate one, so each is
    # compared within its group, not with every other candidate (40 queries
    # made about 114 million pairs).
    kept = [t for t in tables if not any(g < frozenset(t["grain"]) for g in same[tuple(t["covers"])])]
    weight = {str(r["qid"]): r["rank"] if "rank" in r else (r.get("median_ms") or 0) * (r.get("count") or 1) for r in rs}
    kept.sort(key=lambda t: (-sum(weight.get(q, 0) for q in t["covers"]), len(t["grain"]), t["grain"]))
    return kept[:LATTICE_CAP], kept[LATTICE_CAP:]


def extracted_sources(obj: dict[str, Any] | None) -> set[str]:
    """The sources the model already declares an extract on (`#(extract)` on
    the source), read from its tags: not proposed again."""
    return set(((obj or {}).get("declared") or {}).get("extracts") or [])


# The line Publisher logs (binding_lifecycle.ts, logDryRunFallback) for each
# BigQuery source whose string fields its collation probe could not all
# judge, with `sourceName` and `reason` in the JSON after it. Publisher says
# this nowhere else: no load warning, status or REST field carries it.
PROBE_LOG = "BigQuery dry run could not judge every string field of a source"


def probe_gaps(logs: list[pathlib.Path]) -> dict[str, str]:
    """By source name, why Publisher's collation probe did not judge every
    string field of the source (`dry_run_failed`, `probe_failed`, ...), read
    from the server logs given. Publisher answers a query that compares one
    of those strings live, whatever table it has. A source the logs do not
    name has no probe result here: a probe that succeeded is not logged.
    Reads the console form (`warn: <text> {json}`) and a JSON line."""
    out: dict[str, str] = {}
    for path in logs:
        for line in path.read_text(errors="replace").splitlines():
            at = line.find(PROBE_LOG)
            if at < 0:
                continue
            brace = line.find("{", at)
            try:
                fields = json.loads(line if line.lstrip().startswith("{") else line[brace:])
            except ValueError:
                continue
            src, why = fields.get("sourceName"), fields.get("reason")
            if src and why:
                out.setdefault(str(src), str(why))
    return out


_DATE_OR_TIME = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$")


def compared_fields(r: dict[str, Any], run: pathlib.Path) -> list[str]:
    """The fields a replayed query groups or filters by that may be strings,
    which a table compares as its source does only if Publisher proved it.
    A grouped field is a string when its saved answers (`rows/<qid>.json`)
    hold a string that is not a date or a time, and not one when they hold
    only numbers, booleans, dates or times. A filtered field is typed by the
    same answers when the query also groups by it; otherwise its type is not
    in the replay, so it counts (fail closed, as Publisher does)."""
    shape = r.get("shape") or {}
    try:
        answers = json.loads((run / "rows" / f"{r['qid']}.json").read_text())
    except (OSError, ValueError, KeyError):
        answers = []
    answers = answers if isinstance(answers, list) else []

    def is_string(field: str) -> bool:
        col = field.split(".")[-1]
        seen = [a.get(col) for a in answers if isinstance(a, dict) and a.get(col) is not None]
        if not seen:
            return True
        return any(isinstance(v, str) and not _DATE_OR_TIME.match(v) for v in seen)
    fields = list(dict.fromkeys([*(shape.get("groupedBy") or []), *(shape.get("filteredBy") or [])]))
    return [f for f in fields if is_string(f)]


def collation_summary(preds: list[dict[str, Any]]) -> dict[str, list[str]]:
    """The queries a replay showed run live instead of from a stored table
    over a string comparison (`refused`), those forecast live because
    Publisher's collation probe did not judge their source's strings
    (`probe`), and those forecast to read a stored table that no replay read
    from a built one of its kind (`unknown`), across every option."""
    return {"refused": sorted({p["qid"] for p in preds if str(p.get("why_not") or "").startswith("COLLATION:")}),
            "probe": sorted({p["qid"] for p in preds if str(p.get("collation") or "").startswith("probe:")}),
            "unknown": sorted({p["qid"] for p in preds if p.get("collation") == "unknown"})}


def collation_lines(c: dict[str, list[str]] | None) -> list[str]:
    """The report's lines for collation_summary."""
    if not c:
        return []
    out = []
    if c.get("refused"):
        out.append(f"collation: {len(c['refused'])} quer{'y' if len(c['refused']) == 1 else 'ies'} "
                   f"({', '.join(c['refused'][:5])}) ran live in a replay instead of from a stored "
                   f"table, which may not compare their strings as the warehouse does; each is "
                   f"forecast live on a table of that kind")
    if c.get("probe"):
        out.append(f"collation probe: {len(c['probe'])} quer{'y' if len(c['probe']) == 1 else 'ies'} "
                   f"({', '.join(c['probe'][:5])}) are forecast live on every table: Publisher's log "
                   f"says its collation probe did not judge their source's strings, and it answers a "
                   f"query that compares one of them live")
    if c.get("unknown"):
        out.append(f"collation unknown: {len(c['unknown'])} quer{'y' if len(c['unknown']) == 1 else 'ies'} "
                   f"({', '.join(c['unknown'][:5])}) are forecast to read a stored table that no replay "
                   f"read them from, so whether it compares their strings as the warehouse does is not "
                   f"known. Their forecast assumes it does. Fix: build the option and replay the "
                   f"workload, then simulate again")
    return out


def extract_skips(rows: list[dict[str, Any]], live: list[dict[str, Any]]) -> list[str]:
    """Why queries were not used to propose an extract: an extract is
    proposed only from queries answered live with a path report's shape."""
    out = []
    if not rows:
        return ["the replay holds no queries"]
    groups: dict[str, list[str]] = {}
    used = {id(r) for r in live}
    for r in rows:
        if id(r) in used:
            continue
        k = rules.kind(r)
        if k is None:
            reason = ("no path report says what answered it (a server too old to send one, or a "
                      "host behind a proxy that did not), so it is not known to run live")
        elif k != rules.LIVE:
            reason = f"a table ({k}) already answers it"
        else:
            reason = "its path report has no query shape, so the columns it reads are unknown"
        groups.setdefault(reason, []).append(str(r.get("qid")))
    for reason, qids in groups.items():
        out.append(f"{len(qids)} quer{'y' if len(qids) == 1 else 'ies'} left out ({', '.join(qids[:5])}"
                   f"{', ...' if len(qids) > 5 else ''}): {reason}")
    return out


def rollup_measure(m: str, grain: list[str], obj: dict[str, Any], source: str | None = None) -> bool:
    """Whether a rollup at `grain` may hold `m`: a measure the model declares
    (never a dimension, nor an aggregate written in the query) that adds up,
    or a distinct count whose field is in the grain (Publisher #2140,
    docs/preaggregation.md, "A distinct count needs its field in the
    grain"). Read from `source`'s own measures when the model declares it,
    else from every source's. With no model text to read, every measure is
    allowed, as before."""
    kinds = {**(obj.get("measure_kinds") or {}), **(obj.get("source_measure_kinds") or {}).get(source, {})}
    if not kinds:
        return True
    name = m.split(".")[-1]
    if name not in kinds:
        return False
    if kinds[name] is None:
        return True
    need = {**(obj.get("distinct_needs") or {}),
            **(obj.get("source_distinct_needs") or {}).get(source, {})}.get(name)
    return need is not None and set(need) <= set(grain)


def answer_tables(rows: list[dict[str, Any]], obj: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """One stored answer per query still answered live, whatever its speed
    and whatever else could answer it (--answers): the stored_results forms,
    asked for every live query rather than only the slow ones no rollup or
    copy serves."""
    return stored_results(rows, [], {**(obj or {}), "stored_results": True}, every=True)


def plain_names(code: str) -> str:
    """Code with no backticks round a name that needs none: `` `orders` `` is `orders`."""
    return re.sub(r"`([A-Za-z_]\w*)`", r"\1", code)


VIEW_CALL = re.compile(r"^\s*run\s*:\s*([A-Za-z_]\w*)\s*->\s*([A-Za-z_]\w*)\s*$")
QUERY_CALL = re.compile(r"^\s*run\s*:\s*([A-Za-z_]\w*)\s*$")


def query_ident(qid: str) -> str:
    """A Malloy name for a query's stored result: `stored_` and its id."""
    return "stored_" + (re.sub(r"\W+", "_", str(qid)).strip("_").lower() or "query")


def fast_elsewhere(r: dict[str, Any], tables: list[dict[str, Any]], obj: dict[str, Any]) -> str | None:
    """Which candidate already serves this query fast, or None: a rollup or
    a stored copy that covers it (a copy with every source the query joins
    stored too) and is forecast under `slow_query_ms`, said with its
    forecast. One that would still leave it slow (a rollup near its source's
    rows, a distinct count over a large copy) does not."""
    slow = obj.get("slow_query_ms") or SLOW_QUERY_MS
    stored = (set((obj.get("declared") or {}).get("materialized") or {})
              | {t["source"] for t in tables if t.get("kind") == "materialized"})
    for t in tables:
        if t.get("kind") not in ("rollup", "materialized") or not covers(t, r)[0]:
            continue
        if t["kind"] == "materialized" and joined_sources(r, obj) - stored:
            continue
        ms = costmodel.read_forecast(t, r, {"table_read_ms": 40.0, **obj})["ms"]
        if ms <= slow:
            return f"{table_name(t)} serves it in about {span(ms)}"
    return None


def stored_results(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
                   obj: dict[str, Any], every: bool = False,
                   ad_hoc: bool = False, extract: bool = False) -> list[dict[str, Any]]:
    """An exact stored result for each slow live query (over `slow_query_ms`)
    that no candidate rollup or fast copy serves (fast_elsewhere), proposed
    by default (`[performance] stored_results = false` or `--no-answers`
    turns it off). Each is a model change (`model_change`, tier `model
    change`) that says the line to add (`annotation`):

    - a query that calls a named view as written (`run: s -> v`): `#(materialize)`
      on that view. It answers only a call of the view as written, so every
      live query that calls it is among its `answers`;
    - a query that calls a named query (`run: q`): `#(materialize)` on that query;
    - otherwise (an ad hoc query) nothing by default: the answer form (a new
      named query with `#(materialize)`, its caller rewritten to `run:` it)
      serves only the new call, so a confirm replay of the workload as
      written never reads it. `--answers` proposes it for every query.

    Never proposed for a result that nests, a view or query that reads a
    given, or a source behind a row-level gate (gated_sources): Publisher
    never builds those (persisted_view_compile.ts). Each one left out, and
    why, is in `obj["result_skips"]`. Scored like any table: read time from
    its rows (the replay's row count of the answer), build time the query's
    own live time.

    `extract` asks for the same results kept in managed storage, by
    `#(extract)` on the view or the named query (managed_tables). A result of
    one row is kept there like any other. An ad hoc query never is: the line
    goes on something the model already names."""
    if obj.get("stored_results") is False:
        return []
    slow = obj.get("slow_query_ms") or SLOW_QUERY_MS
    defs = obj.get("model_definitions") or {"views": {}, "queries": {}}
    gated = obj.get("gated_sources") or {}
    declared = set((obj.get("declared") or {}).get("results") or [])
    out: dict[str, dict[str, Any]] = {}
    skips: list[str] = []
    for r in rows:
        if rules.kind(r) not in (rules.LIVE, None) or not r.get("shape") or r.get("median_ms") is None:
            continue
        if not every and r["median_ms"] <= slow:
            continue
        served = None if every else fast_elsewhere(r, tables, obj)
        if served:
            skips.append(f"{r['qid']}: {served}")
            continue
        text = r.get("query") or ""
        code = plain_names(rules.code_only(text)).strip()
        src = r["shape"].get("sourceName")
        view, query = VIEW_CALL.match(code), QUERY_CALL.match(code)
        d: dict[str, Any] | None = None
        if view and f"{view.group(1)}.{view.group(2)}" in defs["views"]:
            form, d = "view", defs["views"][f"{view.group(1)}.{view.group(2)}"]
            key = f"view:{view.group(1)}.{view.group(2)}"
        elif query and query.group(1) in defs["queries"]:
            form, d = "query", defs["queries"][query.group(1)]
            key = f"query:{query.group(1)}"
            src = d.get("source") or src
        else:
            form, key = "answer", f"answer:{r['qid']}"
        why = None
        if form == "answer" and extract:
            why = ("an ad hoc query: one line keeps the result of a view or a named query, and this calls neither. "
                   "A named query for it is a change to the model, for a person")
        elif form == "answer" and not (every or ad_hoc):
            # The answer form serves only `run: <new query>`, and the workload
            # sends the query as written, so a confirm replay can never see
            # the table: the forecast would promise what no replay confirms.
            why = ("an ad hoc query: storing it adds a named query and rewrites its callers, "
                   "which a replay of the workload as written cannot confirm (--rewrite-callers "
                   "proposes it, confirmed over the rewritten workload)")
        elif key in declared:
            why = f"the model already stores {key.split(':', 1)[1]}"
        elif (d["nests"] if d else bool(NESTS.search(code))):
            why = "its result nests (nested_result)"
        elif not extract and (d["one_row"] if d else groups_by_nothing(code)):
            why = ONE_ROW_WHY
        elif r.get("givens") or (d["reads_given"] if d else bool(READS_GIVEN.search(code))):
            why = "it reads a given (reads_given)"
        elif src in gated:
            why = f"{src} has {gated[src]} (a stored result is never built over a gated source)"
        elif extract and src in extracted_sources(obj):
            why = f"{src} is already kept in managed storage, so this would be a copy made from that copy: a change for a person to weigh"
        elif r.get("n_rows") is None and form == "answer" and every:
            why = "the replay did not count its rows"
        if why:
            skips.append(f"{r['qid']}: {why}")
            continue
        if key in out:
            t = out[key]
            t["answers"].append(r["qid"])
            t["build_ms"] = max(t["build_ms"], r["median_ms"])
            continue
        line = "#(extract)" if extract else "#(materialize)"
        if form == "view":
            name = f"stored view {view.group(1)}.{view.group(2)}"
            note = (f"{line} on the line above `view: {view.group(2)} is` in {d['file']}:{d['line']} "
                    f"(source {view.group(1)}); it serves `run: {view.group(1)} -> {view.group(2)}` as written")
            annotation = line
        elif form == "query":
            name = f"stored query {query.group(1)}"
            note = (f"{line} on the line above `query: {query.group(1)} is` in "
                    f"{d['file']}:{d['line']}; it serves `run: {query.group(1)}` as written")
            annotation = line
        else:
            ident = query_ident(r["qid"])
            body = re.sub(r"^\s*run\s*:\s*", "", text.strip())
            name = f"stored result of {r['qid']}"
            annotation = f"#(materialize)\nquery: {ident} is {body}"
            target = obj.get("target_model") or "the model"
            note = (f"add the named query {ident} with #(materialize) to {target}, "
                    + (f"above its `export {{ }}` line (a name is exported only after it is "
                       f"defined), add {ident} to that list (a materialized query {target} does not "
                       f"export is unreachable and never built), "
                       if obj.get("target_exports") else "")
                    + f"and rewrite the caller of {r['qid']} to `run: {ident}`")
        out[key] = {"kind": "answer", "form": form, "source": src, "name": name, "grain": [], "measures": [],
                    "answers": [r["qid"]], "rows": r.get("n_rows"),
                    "build_bytes": r.get("query_cost_bytes"), "build_ms": r["median_ms"],
                    # On a view or named query the model has, it is an annotation, part of the edit; an ad hoc
                    # query becomes a new named query and its caller is rewritten: a model change for a person.
                    "tier": "annotation" if form in ("view", "query") else "model change",
                    "view": (view.group(2) if form == "view" else query.group(1) if form == "query" else ident),
                    "model_change": form not in ("view", "query"), "stored_result": True,
                    "annotation": annotation, "change": note, **({"location": LAKE} if extract else {}),
                    **({"file": d["file"], "line": d["line"]} if d else {})}
    obj["result_skips"] = skips
    return list(out.values())


def import_forms(repo: pathlib.Path | None) -> dict[str, dict[str, str | None]]:
    """For each .malloy file, the files it imports directly, each with the names it takes as written (`a, b is c`), or
    None when it imports the whole file."""
    out: dict[str, dict[str, str | None]] = {}
    for f in config.malloy_files(repo) if repo and repo.is_dir() else []:
        file = f.relative_to(repo).as_posix()
        out[file] = {posixpath.normpath(posixpath.join(posixpath.dirname(file), m.group(2))): m.group(1) and " ".join(m.group(1).split())
                     for m in IMPORT.finditer(rules.code_only(f.read_text()))}
    return out


ALREADY = "measured: already answered by a table"       # a prediction's `method` for a query no new table changes


def named_elsewhere(repo: pathlib.Path | None, t: dict[str, Any]) -> list[str]:
    """Where the model's own text names a view or a named query again, apart from declaring it, as `file:line`. The
    server refuses a whole version in which another view or query refines or nests a copied view (`extract-refined`).
    Whether a use is one of those is not read here: any other naming of it counts, so a good table is left out now and
    then, and none is offered that fails the load for a reason the text shows."""
    out = []
    for f in config.malloy_files(repo) if repo and repo.is_dir() else []:
        file, text = f.relative_to(repo).as_posix(), plain_names(rules.code_only(f.read_text()))
        text = IMPORT.sub(lambda m: "\n" * m.group(0).count("\n"), text)        # an import of its name is no use of it
        for m in re.finditer(rf"\b{re.escape(t['view'])}\b", text):
            line = text.count("\n", 0, m.start()) + 1
            if not ((file, line) == (t.get("file"), t.get("line")) and re.match(r"\s+is\b", text[m.end():])):
                out.append(f"{file}:{line}")
    return out


def copy_calls(rows: list[dict[str, Any]], t: dict[str, Any], family: set[str],
               forms: dict[str, dict[str, str | None]]) -> tuple[dict[str, str], dict[str, str]]:
    """What the server does with each query that names a view or a named query once its result is kept in managed
    storage: those that would fail, and those it cannot be told of, each by query with the reason. A copy is never run
    live, so a query is answered from it or refused (400 EXTRACT_REFINEMENT_REFUSED, extract_reroot_query.ts).

    Only one shape is taken to be answered: the plain call, `run: s -> v` or `run: q`, with nothing added, on the
    view's own source, on the file that declares it or one that imports that whole file. A named query is also answered
    where it is imported by its own name. Three shapes are known to be refused, each seen on a server: a plain call of
    a view on a file that imports only some names of the declaring file, a call through a source that extends the
    view's own, and a nest. Every other query that names it is one it cannot be told of.

    The server says so itself only once a version with the line is loaded, so before a pick this is read from the text."""
    name, src, file, view = t["view"], t["source"], t.get("file"), t["form"] == "view"
    call = rf"run\s*:\s*{re.escape(src)}\s*->\s*{re.escape(name)}" if view else rf"run\s*:\s*{re.escape(name)}"
    fails: dict[str, str] = {}
    unsure: dict[str, str] = {}
    for r in rows:
        code = plain_names(rules.code_only(r.get("query") or "")).strip()
        if not re.search(rf"\b{re.escape(name)}\b", code):
            continue
        at, on = r.get("modelPath"), (r.get("shape") or {}).get("sourceName") or r.get("source")
        names = None if at == file else forms.get(at or "", {}).get(file or "", "")        # None: the whole file is there
        plain = bool(at and file and re.fullmatch(call, code)) and (not view or on == src)
        through = re.fullmatch(rf"run\s*:\s*([A-Za-z_]\w*)\s*->\s*{re.escape(name)}", code) if view else None
        if plain and (names is None or not view and name in [n.strip() for n in names.split(",")]):
            continue
        if plain and names:
            fails[r["qid"]] = (f'it runs on {at}, which takes only some names from {file} (`import {{ {names} }} from`), and that brings '
                               f'the source without the copy. With `import "{posixpath.relpath(file, posixpath.dirname(at) or ".")}"` there, '
                               f"the whole file, the copy would answer it. That is a change to the model, for a person")
        elif through and through.group(1) != src and through.group(1) in family:
            fails[r["qid"]] = f"it calls the view through {through.group(1)}, which extends {src}, and a copy holds the rows of {src} only"
        elif view and re.search(rf"\bnest\s*:\s*{re.escape(name)}\b", code):
            fails[r["qid"]] = "it nests the view, and a copy answers only a call of it"
        else:
            unsure[r["qid"]] = "it is no plain call of it on a file that holds the whole of the file declaring it"
    return fails, unsure


def managed_tables(rows: list[dict[str, Any]], obj: dict[str, Any], repo: pathlib.Path | None, unread: Any = ()) -> list[dict[str, Any]]:
    """The tables one `#(extract)` line would keep in managed storage, for the queries answered live: the result of each
    view and each named query a query calls as written (stored_results), and a copy of each source that is written as a
    query (extracts.propose). Nothing else takes the line without a change to the model, so everything else is in
    `obj["result_skips"]` with its reason:

    - a source written on a table fails the whole load under the line (`extract-not-query`);
    - a source that joins another, or that another joins, is read on two connections once it is copied, which fails the
      whole load too. Copying every one of them is several lines, and is left to a person;
    - a rollup has no form in managed storage;
    - a view or named query that the model names again may fail the whole load too (named_elsewhere);
    - a view or named query that one of these queries uses in a way the copy cannot answer: that query would fail
      (copy_calls). A query it cannot be told of is not among its `answers`, and is named in its `unsure`.

    `unread` holds the queries that are not among `rows`, such as one that fails today: copy_calls reads those too.
    Read from the model's text, so the server's own check of the draft is the last word. A copy is never answered live:
    for a copy of a source, score() counts the queries that would fail under it (`queries_failing`), and an option with
    any is not feasible."""
    asked = {**obj, "stored_results": True}
    skips: list[str] = []
    live = [r for r in rows if rules.kind(r) == rules.LIVE and r.get("shape") and r.get("median_ms") is not None]
    model, joins, parent = obj.get("extract_model") or {}, obj.get("joins") or {}, obj.get("extends") or {}

    def above(name: str | None) -> set[str]:
        seen: set[str] = set()
        while name and name not in seen:
            seen.add(name)
            name = parent.get(name)
        return seen
    results, forms = [], import_forms(repo)
    for t in stored_results(rows, [], asked, every=True, extract=True):
        said = f"the result of the {t['form']} {t['source'] + '.' if t['form'] == 'view' else ''}{t['view']}: "
        again = named_elsewhere(repo, t)
        fails, unsure = copy_calls([*rows, *unread], t, {s for s in {*parent, t["source"]} if t["source"] in above(s)}, forms)
        if fails:
            skips.append(said + "; ".join(f"{q} would fail under a copy of it: {why}" for q, why in fails.items()))
        elif again:
            skips.append(f"{said}the model names it again at {', '.join(again[:3])}. The server refuses a whole version in which another view "
                         f"or query refines or nests a copied one, and whether this is such a use cannot be told from the text")
        else:
            results.append({**t, "answers": [q for q in t["answers"] if q not in unsure], "unsure": unsure})
    by_reason: dict[str, list[str]] = {}       # the queries one line keeps nothing for, by the reason
    for x in asked.get("result_skips") or []:
        qid, _, why = x.partition(": ")
        by_reason.setdefault(why, []).append(qid)
    skips += [f"{', '.join(qs)}: {why}" for why, qs in by_reason.items()]
    left: list[str] = []
    copies = []
    for t in extracts.propose(live, model, extracted_sources(obj), left):
        src = t["source"]
        family = {s for s in {*joins, *parent, src} if src in above(s)}        # the source, and each one that extends it
        joined = sorted({j for s in family for j in joins.get(s, set())} | {s for s, js in joins.items() if js & family and s not in family})
        if not t.get("query_shaped"):
            skips.append(f"a copy of {src}: {src} is written on a table, and the line is taken only by a source written as a query "
                         f"(extract-not-query). Rewriting it is a change to the model, for a person")
        elif joined or t.get("requires"):
            skips.append(f"a copy of {src}: it is joined with {', '.join(joined) or ', '.join(t['requires'])}, which would stay in "
                         f"the warehouse, and a join across the two fails the whole load. Copying each of them is a change for a person")
        else:
            copies.append({**t, "form": "source", "location": LAKE, "tier": "annotation", "model_change": False,
                           "annotation": "#(extract)", "change": f"#(extract) on the line above `source: {src} is`"})
    obj["result_skips"] = skips + left
    return results + copies


def local_server(base: str) -> bool:
    """Whether the Publisher at `base` runs on this machine, so it can read a
    directory here by its path."""
    host = urllib.parse.urlparse(base).hostname or ""
    return host in ("localhost", "127.0.0.1", "::1") or host.endswith(".localhost")


SIM_VERSION = "0.0.0-simulate"


def with_version(location: pathlib.Path) -> pathlib.Path:
    """The directory to dry-run publish. Publisher refuses a package whose
    publisher.json has no `version`, and a hosted draft has none (the platform
    sets it on publish). So a package without one is copied to a temporary
    directory and given SIM_VERSION there; the draft itself is never changed."""
    manifest = location / "publisher.json"
    try:
        meta = json.loads(manifest.read_text())
    except (OSError, ValueError):
        return location
    if meta.get("version"):
        return location
    copy = pathlib.Path(tempfile.mkdtemp(prefix="simulate-")) / location.name
    shutil.copytree(location, copy, ignore=shutil.ignore_patterns(".git", "__pycache__"))
    (copy / "publisher.json").write_text(json.dumps({**meta, "version": SIM_VERSION}, indent=2) + "\n")
    return copy


# Dry-run warnings that say an annotation is an old form the server rewrote:
# the server's word on it, beside the text check in rules.check_annotations.
OLD_FORM_WARNINGS = ("storage-rewritten",)


LOAD_LINE = re.compile(r"^(?P<at>\S+?:\d+): \[(?P<code>[a-z][a-z0-9-]*)\] ", re.M)
# The findings that say this server has nowhere to build an extract: no
# managed DuckLake connection by the `into=` name (`extract-into-invalid`,
# which a miswritten `into=` also gives), or no storage destination over its
# catalog. Each fails the load before any origin is described, so the rest of
# the declaration's checks did not run here.
DESTINATION_CODES = ("extract-into-invalid", "extract-destination-unconfigured")


def message_of(body: str) -> str:
    """The `message` of a server's JSON error, or the body as it is."""
    try:
        return str(json.loads(body).get("message") or body)
    except (ValueError, AttributeError):
        return body


def load_failure(code: int, body: str) -> dict[str, Any]:
    """The table a dry run that would not load stands for: verdict
    `load_fails`, with the load error's `<file>:<line>: [<code>]` lines and
    their codes. A load failure is not a table that does not serve, and not a
    check that could not run: the package as written would not publish."""
    message = message_of(body)
    lines = [l for l in message.splitlines() if LOAD_LINE.match(l)]
    codes = sorted({LOAD_LINE.match(l).group("code") for l in lines})
    return {"name": "(package)", "kind": "refused", "source": "(package)", "grain": [], "measures": [],
            "tier": "dry-run", "verdict": "load_fails", "load_codes": codes, "load_lines": lines,
            "verdict_message": f"the package does not load (HTTP {code}): {message[:600]}"}


def dry_run_publish(base: str, environment: str, name: str, location: pathlib.Path) -> dict[str, Any]:
    """What the server says to a dry-run publish of this folder. For one that would not load: `failed`, its
    load_failure, and the whole message under `warnings`."""
    url = f"{base.rstrip('/')}/api/v0/environments/{environment}/packages?dryRun=true"
    req = urllib.request.Request(url, data=json.dumps({"name": name, "location": str(with_version(location))}).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        # The package would not load: an annotation that cannot be honoured,
        # such as a rollup on a measure it cannot merge, or an #(extract)
        # this server has no destination for. Nothing would serve.
        body = e.read().decode(errors="replace")
        return {"failed": load_failure(e.code, body), "warnings": [{"message": message_of(body)}]}


def dry_run_tables(base: str, environment: str, name: str, location: pathlib.Path
                   ) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """planned_tables of a dry-run publish of this folder."""
    return planned_tables(dry_run_publish(base, environment, name, location), location)


def planned_tables(d: dict[str, Any], location: pathlib.Path) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """The tables an edited package would build, from a dry-run publish (dry_run_publish): each
    with its grain, measures and serve verdict. Nothing is built. Returns
    (tables, the package's error warnings, its OLD_FORM_WARNINGS).

    An extract is `planned` when its declaration binds: it serves on a host
    once built, and is never built here. One refused alone is `refused` with
    its finding's code, except `extract-origin-unreachable`, which says only
    that its origin could not be described from this server: `not_checkable`.
    A package that would not load (a declaration finding, among others) is
    one `load_fails` table (load_failure)."""
    if d.get("failed"):
        return [d["failed"]], [], []
    verdicts = {v.get("sourceName"): v for v in d.get("serveVerdicts") or []}
    tables = []
    if not isinstance(d.get("buildPlan"), dict):
        # Loaded, with no plan: Publisher's dry run sends none when the plan
        # could not be derived or plans no table (package.controller.ts;
        # releases before 0.25.0 also sent none for a package declaring only
        # extracts). That says nothing about its extracts, which is not
        # "no table serves".
        for src in declared_tables(location)["extracts"]:
            tables.append({"name": src, "kind": extracts.KIND, "source": src, "grain": [], "measures": [],
                           "tier": "dry-run", "verdict": "not_checkable", "unreported": True,
                           "verdict_message": f"the extract of {src}: the package loaded, but the dry run "
                                              f"returned no build plan, so it did not say whether the "
                                              f"extract is planned or refused"})
    plan = d.get("buildPlan") or {}
    for s in (plan.get("sources") or {}).values():
        v = verdicts.get(s.get("name")) or {}
        t = {"name": s.get("name"), "tier": "dry-run", "verdict": v.get("verdict"),
             "verdict_message": v.get("message")}
        pre = s.get("preaggregate")
        ex = s.get("extract")
        if isinstance(ex, dict):
            # Planned: a host builds it. It is never live, and nothing here
            # builds it, so no serve verdict applies.
            t.update(kind=extracts.KIND, source=ex.get("sourceName") or ex.get("queryName") or s.get("name"),
                     # What its line is on: a view of a source, a named query, or a source written as a query.
                     form="view" if ex.get("viewName") else "query" if ex.get("queryName") else "source",
                     view=ex.get("viewName") or ex.get("queryName"),
                     grain=[], measures=[], target=ex.get("target"), verdict="planned",
                     verdict_message=f"planned into {ex.get('target')}: built on a host, never here")
        elif pre:
            t.update(kind="rollup", source=pre.get("baseSourceName"),
                     grain=list(pre.get("grainDimensions") or []),
                     measures=list(pre.get("measures") or []))
        elif s.get("origin") in ("view", "query"):
            # A stored view or named query: Publisher names it
            # `<source>__<view>__view` or `<query>__query`. It answers only a
            # call of that view or query by name (stored_view_answers).
            base_name = re.sub(r"__(view|query)$", "", str(s.get("name") or ""))
            src, _, view = base_name.partition("__") if s.get("origin") == "view" else (None, "", base_name)
            t.update(kind="answer", form=s.get("origin"), source=src or base_name, grain=[], measures=[],
                     answers=[], view=view, stored_result=True, plan_name=s.get("name"),
                     name=(f"stored view {src}.{view}" if s.get("origin") == "view"
                           else f"stored query {view}"))
        else:
            t.update(kind="materialized", source=s.get("name"), grain=[], measures=[])
        tables.append(t)
    for name, why in (plan.get("refusedSources") or {}).items():
        said = (why.get("message") or why.get("reason") or json.dumps(why)) \
            if isinstance(why, dict) else str(why)
        reason = why.get("reason") if isinstance(why, dict) else None
        finding = (why.get("extractFinding") or {}) if isinstance(why, dict) else {}
        src = (why.get("name") if isinstance(why, dict) else None) or str(name).split("@")[0]
        if finding.get("code") == "extract-origin-unreachable":
            tables.append({"name": name, "kind": extracts.KIND, "source": src, "grain": [], "measures": [],
                           "tier": "dry-run", "verdict": "not_checkable",
                           "verdict_message": f"not checkable here (extract-origin-unreachable): {said}"})
            continue
        tables.append({"name": name, "kind": "refused", "source": src,
                       "grain": [], "measures": [], "tier": "dry-run", "verdict": "refused",
                       "verdict_message": f"{src} is refused"
                                          + (f" ({finding.get('code') or reason})" if finding.get("code") or reason
                                             else "") + f": {said}"})
    apply_summary(tables, d.get("materializationSummary"))
    warnings = d.get("warnings") or []
    errors = [w.get("message") for w in warnings if w.get("severity") == "error"]
    old = [w.get("message") for w in warnings if w.get("severity") != "error"
           and (w.get("code") in OLD_FORM_WARNINGS
                or any(f"[{c}]" in str(w.get("message")) for c in OLD_FORM_WARNINGS))]
    return tables, errors, old


def rewritten_text(path: pathlib.Path | None) -> dict[str, str]:
    """Each qid's query text in a rewritten workload (--rewritten-workload)."""
    if path is None:
        return {}
    out = {}
    for line in path.read_text().splitlines():
        if line.strip():
            r = json.loads(line)
            out[str(r.get("qid"))] = r.get("query") or ""
    return out


def stored_view_answers(tables: list[dict[str, Any]], rows: list[dict[str, Any]],
                        rewritten: dict[str, str] | None = None) -> None:
    """Fill each dry-run stored view or query with the replayed queries it
    answers: a call of it by name, as written (`run: s -> v`, `run: q`), with
    its rows and its live time as the build time, the way stored_results
    scores one it proposes. `rewritten` is the text each caller sends after
    the candidate rewrites it (rewritten_text): a query matched there is
    answered by the table, and its old live time is its build time."""
    rewritten = rewritten or {}
    for t in tables:
        if t.get("kind") != "answer" or t.get("tier") != "dry-run":
            continue
        for r in rows:
            code = plain_names(rules.code_only(rewritten.get(r["qid"], r.get("query") or ""))).strip()
            v, q = VIEW_CALL.match(code), QUERY_CALL.match(code)
            hit = ((t["form"] == "view" and v and (v.group(1), v.group(2)) == (t["source"], t["view"]))
                   or (t["form"] == "query" and q and q.group(1) == t["view"]))
            if hit:
                t["answers"].append(r["qid"])
                t["rows"] = r.get("n_rows")
                t["build_ms"] = max(t.get("build_ms") or 0, r.get("median_ms") or 0)


NUMBER = re.compile(r"-?\d[\d,]*(?:\.\d+)?(?:[eE][+-]?\d+)?")


def fact_number(v: Any) -> float | None:
    """The first number in a fact's value (`"12,345"`, `"about 1.2e6 bytes"`)."""
    m = NUMBER.search(str(v)) if v is not None else None
    return float(m.group(0).replace(",", "")) if m else None


def dry_run_outcome(tables: list[dict[str, Any]]) -> str:
    """What a candidate's dry run said, for `R predict --dry-run`:
    `load_fails` when the package would not load; `serves` when a table
    would serve or an extract is planned; `not_checkable` when every table it
    named could not be checked here (an extract whose origin this server
    could not describe); else `no_table_serves`."""
    if any(t.get("verdict") == "load_fails" for t in tables):
        return "load_fails"
    if any(t.get("verdict") not in ("live", "refused", "not_checkable") for t in tables):
        return "serves"
    if any(t.get("verdict") == "not_checkable" for t in tables):
        return "not_checkable"
    return "no_table_serves"


def apply_summary(tables: list[dict[str, Any]], summary: Any) -> None:
    """Fold the dry run's `materializationSummary` (one item per table, its
    state and, under simulated materialization, its `facts`) into the tables:
    an item that will not build or serve becomes refused with its reason, and
    a `rowCount`, `bytes` or `buildCost` fact replaces the guess, keeping its
    basis and band. One source for what the server says: the summary, read
    once, beside the build plan it was made from."""
    items = (summary or {}).get("items") if isinstance(summary, dict) else None
    for it in items or []:
        if not isinstance(it, dict):
            continue
        sid = str(it.get("sourceID") or "").split("@")[0]
        names = {it.get("name"), sid}
        t = next((x for x in tables if (x.get("name") in names or x.get("plan_name") in names)
                  and x.get("kind") != "refused"), None)
        if t is None:
            continue
        t["state"] = it.get("state")
        # An extract is never live and never built here: its verdict is the plan's.
        if t.get("kind") != extracts.KIND and (it.get("state") in ("refused", "not_buildable")
                                               or it.get("serves") == "live"):
            t["verdict"] = "refused" if it.get("state") != "awaiting_build" else "live"
            t["verdict_message"] = it.get("message") or it.get("reason") or t.get("verdict_message")
        for f in it.get("facts") or []:
            if not isinstance(f, dict):
                continue
            key = {"rowCount": "rows", "bytes": "bytes", "buildCost": "build_bytes"}.get(f.get("fact"))
            n = fact_number(f.get("value"))
            if key is None or n is None:
                continue
            band = f.get("band") if isinstance(f.get("band"), dict) else None
            t[key] = n
            t[f"{key}_basis"] = f.get("basis") or "predicted"
            t[f"{key}_method"] = f.get("method") or "summary fact"
            if band:
                t[f"{key}_band"] = [fact_number(band.get("low")), fact_number(band.get("high"))]


def block_tables(tables: list[dict[str, Any]],
                 blocked: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """The tables an option may use: every table except those on a source the
    router blocked for a string comparison it cannot prove
    (rules.string_gate_blocks). Each one left out is named in that source's
    entry of `blocked`, under `tables`, so the report says what was not
    proposed and why."""
    kept = []
    for t in tables:
        b = blocked.get(str(t.get("source")))
        if b and t.get("kind") in ("rollup", "materialized"):
            b.setdefault("tables", []).append(table_name(t))
            continue
        kept.append(t)
    return kept


# The path report's kinds for a persisted view or named query: the plan's
# `answer` (a stored result).
STORED_RESULT_KINDS = ("view", "query")


def table_kind(served_kind: str | None) -> str | None:
    """The plan's kind of table for a path report's kind: a stored view or
    named query is the plan's `answer`; every other kind is spelt the same."""
    return "answer" if served_kind in STORED_RESULT_KINDS else served_kind


def served_coverage(tables: list[dict[str, Any]], served: list[dict[str, Any]]) -> list[str]:
    """Which queries each table answers, read off a replay of the candidate
    under simulated materialization: the path report's table, matched to a
    candidate by kind and source. A table so matched answers exactly those
    queries (`coverage_basis: exact`). Two candidates of one kind on one
    source cannot be told apart this way, so they keep the grain rule; the
    names of those are returned. A stored view or named query (`answer`)
    answers only a call of it by name (stored_view_answers): it keeps those
    of its calls the replay saw a stored result answer."""
    hits: dict[tuple[str, str], list[str]] = {}
    stored: set[str] = set()
    for r in served:
        sb = r.get("served_by") or {}
        if sb.get("kind") in ("live", None):
            continue
        if sb["kind"] in STORED_RESULT_KINDS:
            stored.add(r["qid"])
            continue
        src = (r.get("shape") or {}).get("sourceName") or r.get("source")
        hits.setdefault((sb["kind"], str(src)), []).append(r["qid"])
    for t in tables:
        if t.get("kind") == "answer" and t.get("answers") is not None:
            t["answers"] = [q for q in t["answers"] if q in stored]
            t["coverage_basis"] = "exact"
    by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for t in tables:
        if t.get("kind") in ("rollup", "materialized"):
            by_key.setdefault((t["kind"], str(t["source"])), []).append(t)
    ambiguous = []
    for key, ts in by_key.items():
        if len(ts) > 1:
            ambiguous += [table_name(t) for t in ts]
            continue
        ts[0]["answers"] = sorted(hits.get(key, []))
        ts[0]["coverage_basis"] = "exact"
    return ambiguous


# A refusal the router answers for a table it would serve: the replay keeps the
# body's text, `HTTP <status>: {...}`, which may be cut short.
REFUSAL_REASON = re.compile(r'"reason"\s*:\s*"([A-Z_]+)"')
REFUSAL_SOURCE = re.compile(r'source \\?"([A-Za-z_][\w]*)\\?"')
REFUSAL_CLASS = re.compile(r"reason: ([a-z_]+)")


def served_refusals(tables: list[dict[str, Any]],
                    served: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The queries a replay under simulated materialization saw refused (4xx),
    each with its status, reason and the source the refusal names. A refusal
    there is one the built table meets too: the router refuses the same way
    whether the table exists or not, which no dry run shows. Each table on a
    named source is marked `served_refusals` (its queries are refused, not
    answered), and the list is returned for the report."""
    out = []
    for r in served:
        err = str(r.get("error") or "")
        m = re.match(r"HTTP (4\d\d)", err)
        if not m:
            continue
        # The call log keeps the body's `reason` whole; the error text is cut.
        logged = [c.get("error_reason") for c in r.get("call_log") or [] if c.get("error_reason")]
        reason = REFUSAL_REASON.search(err)
        src = REFUSAL_SOURCE.search(err)
        cls = REFUSAL_CLASS.search(err)
        out.append({"qid": r.get("qid"), "status": int(m.group(1)),
                    "reason": logged[-1] if logged else (reason.group(1) if reason else None),
                    "reason_class": cls.group(1) if cls else None,
                    "source": src.group(1) if src else None})
    for t in tables:
        mine = [x["qid"] for x in out if x["source"] and x["source"] == str(t.get("source"))]
        if mine:
            t["served_refusals"] = sorted(mine)
    return out


def simulated_replay(rows: list[dict[str, Any]], meta: dict[str, Any]) -> bool:
    """Whether a replay ran on a server simulating materialization: Measure's one test
    (boxes/measure_replay.simulated), over the run's own pin and its rows."""
    from boxes import measure_replay
    return measure_replay.simulated({measure_replay.MATERIALIZATION_MODE: meta.get("materializationMode")}, rows)


# ------------------------------------------------------------------ prediction

def table_name(t: dict[str, Any]) -> str:
    """A table's name: the one it was given, else its kind, source and grain."""
    return t.get("name") or f"{t['kind']} of {t['source']} by {','.join(t.get('grain') or []) or '-'}"


def table_bytes(t: dict[str, Any], obj: dict[str, Any]) -> float | None:
    """About how many bytes a table stores: what a build reported, a stored
    copy's source size (`source_bytes`), or a counted table's rows times 8
    bytes a column. None when nothing says."""
    if t.get("bytes") is not None:
        return t["bytes"]
    if t["kind"] == "materialized":
        return (obj.get("source_bytes") or {}).get(t["source"])
    if t["kind"] == extracts.KIND:
        # Its selected columns over every row. The warehouse's size of the
        # source is a different number (another format, every column).
        return None if t.get("rows") is None else t["rows"] * 8 * max(1, len(t.get("columns") or []))
    if t.get("rows") is not None:
        return t["rows"] * 8 * max(1, len(t.get("grain") or []) + len(t.get("measures") or []))
    return None


# A size worked out from rows is 8 bytes a column, and its most twice that: a
# text column is wider than a number.
WIDE_COLUMN = 2


def table_bytes_most(t: dict[str, Any], obj: dict[str, Any]) -> float | None:
    """The most a table can hold, and so the most one read of it scans:
    table_bytes, wider where that is an estimate from its rows."""
    size = table_bytes(t, obj)
    return size * WIDE_COLUMN if size is not None and stored_basis(t, obj) == ROWS_BASIS else size


# Where a build's bytes come from when no query of its own was sized: the
# largest live query on its source, or, for a new source nothing reads yet, the
# largest query it replaces. A build may read more columns than either.
LARGEST_QUERY, LARGEST_REPLACED = "largest query on the source", "largest query it replaces"


def build_bounds(t: dict[str, Any], got: float | None, basis: str | None, most: float | None,
                 rows: list[dict[str, Any]], obj: dict[str, Any]) -> dict[str, Any]:
    """The least and the most one build of `t` reads, by how `got` is known.
    Measured, or a dry run of the build's own query: that number. A size the
    build can at most read (the server's fact, the source's whole size): from
    the largest query on the source up to it. A query standing in for the
    build: from that query up to the size of every source the build reads, and
    no upper bound when one of them has no known size. `build_bytes_high` on a
    table written by hand is its most."""
    if got is None or basis in ("measured", dry_run_bytes.DRY_RUN):
        return {"bytes_low": got, "bytes_high": got}
    if t.get("build_bytes_high") is not None:
        return {"bytes_low": min(got, t["build_bytes_high"]), "bytes_high": max(got, t["build_bytes_high"])}
    if basis in (LARGEST_QUERY, LARGEST_REPLACED):
        # A table over a new source reads what the queries it replaces read.
        mine = [r for r in rows if r["qid"] in (t.get("answers") or [])]
        reads = ({t["source"]} if basis == LARGEST_QUERY else
                 {(r.get("shape") or {}).get("sourceName") or r.get("source") for r in mine})
        joined = mine or [r for r in rows if t.get("grain") and covers(t, r)[0]]
        reads |= {s for r in joined for s in joined_sources(r, obj)}
        sizes = [(obj.get("source_bytes") or {}).get(s) for s in reads]
        return {"bytes_low": got, "bytes_high": max(got, sum(sizes)) if sizes and None not in sizes else None}
    if basis == "summary fact" and not t.get("build_bytes_basis"):
        # The server said nothing: the size of the stored view's own query, or one a person wrote.
        return {"bytes_low": got, "bytes_high": got}
    return {"bytes_low": min(got, costmodel.MIN_BYTES if most is None else most), "bytes_high": got}


def ran_at(r: dict[str, Any]) -> dict[str, Any]:
    """When each logged run of a query started and over how many days, for a
    warehouse billed while it runs; empty when the workload does not say."""
    log = r.get("logged") or {}
    return {"at": log["at"], "at_days": log["days"]} if log.get("at") and log.get("days") else {}


WAREHOUSE, LAKE = "warehouse", "lake"
ROWS_BASIS = "rows x 8 bytes a column"


def stored_basis(t: dict[str, Any], obj: dict[str, Any]) -> str:
    """How a table's stored size is known, as table_bytes works it out:
    "unknown" whenever table_bytes has no number."""
    if t.get("bytes") is not None:
        return "a build or the server reported it"
    if table_bytes(t, obj) is None:
        return "unknown"
    if t["kind"] == "materialized":
        return "source_bytes (the warehouse's size)"
    return ROWS_BASIS


def count_by(xs: Any) -> dict[str, int]:
    """How many of each value, in sorted order."""
    out: dict[str, int] = {}
    for x in xs:
        out[x] = out.get(x, 0) + 1
    return dict(sorted(out.items()))


def table_location(t: dict[str, Any], obj: dict[str, Any]) -> str:
    """Where one table lives, so it is priced there: `warehouse` (the source's
    own database, billed by the warehouse's price) or `lake` (the managed
    DuckLake, billed as compute time and GB stored). A table that says its
    own `location` keeps it. Otherwise an extract lives in the lake, and so
    does a stored answer under `lake` (an `#(extract)` on its named
    query). Every other table (a rollup, a stored copy, a stored answer
    elsewhere) lives in the warehouse: `storage=` is retired, so nothing is
    proposed into a storage destination by it."""
    if t.get("location") in (WAREHOUSE, LAKE):
        return t["location"]
    if t.get("kind") == extracts.KIND:
        return LAKE
    if t.get("kind") == "answer" and obj.get("table_storage") == "lake":
        return LAKE
    return WAREHOUSE


def router_order(t: dict[str, Any]) -> tuple[int, int, str]:
    """The order Publisher's router tries tables in, so a query is scored on
    the table that would answer it: a stored result of the exact view or
    query called, then rollups with the fewest grain fields first (then by
    name), then the stored copy (serve/leg.ts makeLegs, domain/read_cost.ts
    byReadCost). The option's own list order decided before, so a copy listed
    ahead of a rollup took the rollup's queries."""
    rank = {"answer": 0, "rollup": 1, "materialized": 2}.get(t.get("kind"), 3)
    return rank, len(t.get("grain") or []) if rank == 1 else 0, table_name(t)


def score(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
          obj: dict[str, Any], label: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """One option: these tables added. Its predicted time and cost, and per
    query the predicted time with its band and how it was forecast. Each
    table is priced where it lives (table_location)."""
    cache_ms = obj.get("cache_ms") or 250.0
    serving = [t for t in tables if t.get("verdict") not in ("live", "refused", "load_fails")]
    # An extract replaces its source: a warehouse table that would read it
    # is refused, and a query it cannot answer fails (extracts.py, rules 3
    # to 5).
    extracted = {t["source"]: t for t in serving if t["kind"] == extracts.KIND}
    refused_readers = extract_readers(serving, obj)
    serving = [t for t in serving if t not in [t_ for t_, _ in refused_readers]]
    # A stored copy of a source whose parent (up the extends chain) the model
    # declares with storage= is refused: upstream_table_unusable.
    over_stored = [(t, p_) for t in serving if t["kind"] == "materialized"
                   for p_ in [stored_upstream(t["source"], [], obj)] if p_]
    serving = [t for t in serving if t not in [t_ for t_, _ in over_stored]]
    model = obj.get("extract_model") or {"fields": {}, "joins": {}, "keys": {}}
    failing: list[str] = []
    stored = {t["source"] for t in serving if t["kind"] == "materialized"}
    routed = sorted(serving, key=router_order)
    preds: list[dict[str, Any]] = []
    before, after, low, high = [], [], [], []
    saved = lake_read_ms = 0.0
    live: list[dict[str, Any]] = []         # what the warehouse answers live, and table_reads from a stored table
    table_reads: list[dict[str, Any]] = []
    lake_low = lake_high = 0.0
    lake_reads: list[dict[str, Any]] = []
    for r in rows:
        count = r.get("count") or 1
        hit, why = None, None
        src = (r.get("shape") or {}).get("sourceName")
        fail = extracts.fails(r, model, extracted, joined_sources(r, obj)) if extracted else None
        if fail:
            failing.append(r["qid"])
        elif extracted:
            # Its own copy, or the copy of the source it extends.
            hit = extracted.get(extracts.copy_read(src, model, extracted) or "")
        evidence = (obj.get("stored_reads") or {}).get(str(r.get("qid"))) or {}
        gap, probed_out = (obj.get("probe_gaps") or {}).get(str(src)), False
        for t in [] if (fail or hit) else routed:
            no = next((x for x in evidence.get("refused") or [] if table_kind(x["kind"]) == t["kind"]), None)
            ok, w = covers(t, r, unstored_joins=joined_sources(r, obj) - stored, probe_gap=gap,
                           replay_refused=no)
            if speed_rules.miss_code(w) == "COLLATION_PROBE":
                probed_out = True
            if ok:
                hit = t
                break
            # A stored result answers only its own queries: say why the
            # other tables pass this one over instead.
            why = why or (w if speed_rules.miss_code(w) not in speed_rules.NOT_FOR_THIS_QUERY else None)
        if not (fail or hit or why) and routed:
            # Every table passed it over only for being on another source or
            # for not naming it, so say that for the option. An option with
            # no tables (the baseline) has nothing to say and stays empty.
            why = (f"{speed_rules.NO_TABLE_ON_SOURCE}: no table in this option reads {src}"
                   if src and all(t.get("source") != src for t in routed)
                   else f"{speed_rules.NOT_LISTED_BY_ANY}: not among the queries its tables answer")
        why = fail or why
        if not serving and tables:
            why = f"{speed_rules.NO_TABLE_SERVES}: " + "; ".join(
                f"{t.get('name')}: {t.get('verdict_message') or t.get('verdict')}" for t in tables)
        already = rules.kind(r) not in (rules.LIVE, None)
        ms = r["median_ms"]
        cache = 0.0 if already else costmodel.cache_rate(r, obj)
        missing = None      # why the table that answers it has no forecast
        # A table would have answered it but for the probe: say so, so the
        # report never calls it unknown.
        collation = f"probe: {gap}" if probed_out and not hit else None
        # A run the warehouse's result cache answers is free and quick; a
        # table has no such cache.
        was = (1 - cache) * ms + cache * min(cache_ms, ms)
        if hit and not already:
            f = costmodel.read_forecast(hit, {**r, "today_ms": was}, obj)
            new, lo, hi, method = f["ms"], f["low"], f["high"], f["method"]
            missing = f.get("cannot_tell")
            # Whether the table compares this query's strings as the
            # warehouse does is known only from a replay in which a built
            # table of its kind answered it. Otherwise the stored read is
            # assumed, and said to be.
            collation = ("served" if any(table_kind(x["kind"]) == hit["kind"] for x in evidence.get("served") or [])
                         else "unknown")
        else:
            new = lo = hi = was
            method = ALREADY if already else "measured live"
        saved += (was - new) * count
        # Where the query runs: where its table lives, else the warehouse.
        if already:
            sb = r.get("served_by") or {}
            where = (LAKE if rules.ran_on(sb.get("kind"), sb.get("tier"), r.get("served_from")) == rules.LAKE
                     else WAREHOUSE)
        else:
            where = table_location(hit, obj) if hit else WAREHOUSE
        # What one live run scans: what it reported, else its dry run.
        read_bytes, bytes_basis = dry_run_bytes.live_bytes(r)
        bytes_basis = bytes_basis or "unknown"
        bounds: dict[str, Any] = {}      # a table read's least and most bytes, when they are not one number
        # One live run as it is billed today, whatever answers it in this option.
        today = {"ms": ms, "bytes": read_bytes, "cache": cache, "tables": 1 + len(joined_sources(r, obj)), **ran_at(r)}
        # Every 0 below is known, so its basis says why: an unknown is None
        # with basis `unknown`, never 0.
        if where == LAKE:
            lake_read_ms += new * count
            lake_low, lake_high = lake_low + lo * count, lake_high + hi * count
            if hit and not already:
                lake_reads.append({"count": count, "table": table_name(hit), "today": today, "logged": r.get("logged")})
            # Read in the lake: it scans no warehouse bytes.
            read_bytes, bytes_basis = 0, "lake"
        elif hit and not already:
            # A warehouse table's read scans at most the table: its size when
            # known, else unknown (never 0, which is a cache hit).
            read_bytes, bytes_basis = f.get("bytes"), "measured"
            bounds = {"bytes_low": read_bytes, "bytes_high": read_bytes}
            if read_bytes is None:
                read_bytes = table_bytes(hit, obj)
                bytes_basis = "unknown" if read_bytes is None else "table size"
                # Before a build: at least the warehouse's minimum, at most the whole table.
                bounds = {"bytes_low": costmodel.MIN_BYTES if read_bytes is None else min(costmodel.MIN_BYTES, read_bytes),
                          "bytes_high": table_bytes_most(hit, obj)}
            table_reads.append({"count": count, "ms": new, "ms_low": lo, "ms_high": hi, "bytes": read_bytes,
                                **bounds, "cache": 0.0, "qid": r["qid"],
                                "table": table_name(hit), "logged": r.get("logged"), "today": today, **ran_at(r)})
        elif already:
            live.append({"count": count, "ms": new, "bytes": read_bytes, "cache": 0.0, **ran_at(r)})
        elif fail:
            # It errors: it scans nothing and runs nowhere.
            read_bytes, bytes_basis, where = 0, "fails", None
        else:
            live.append({**today, "count": count})
        before.append((was, count))
        after.append((new, count))
        low.append((lo, count))
        high.append((hi, count))
        preds.append({"option": label, "qid": r["qid"], "source": r.get("source"), "count": count,
                      "bytes": read_bytes, **bounds, "bytes_basis": bytes_basis, "ran_on": where,
                      # What check() prices a live run by: its time with no result cache, and how many tables it reads.
                      "uncached_ms": ms, "reads_tables": today["tables"],
                      "cache_hit_rate": cache, "before_ms": round(was, 1),
                      "predicted_ms": round(new, 1), "low_ms": round(lo, 1), "high_ms": round(hi, 1),
                      "method": method, "covered": bool(hit or already), "fails": bool(fail),
                      # A stored copy reads a distinct count at its own speed:
                      # check() calibrates the two apart.
                      "distinct_count": bool(r.get("distinct_count")),
                      # For a forecast stored read: `served` when a replay read
                      # it from a built table of that kind, `unknown` otherwise;
                      # `probe: <reason>` for one forecast live because
                      # Publisher's collation probe of its source failed.
                      "collation": collation,
                      # A query an extract cannot answer has no answer: it fails.
                      "answered_by": ("fails" if fail else hit["kind"] if hit and not already
                                      else rules.kind(r)),
                      "table": (table_name(hit) if hit and not already
                                else (r.get("served_by") or {}).get("tableId")),
                      "why_not": None if hit or already else why,
                      "cannot_tell": missing})

    def objective_value(xs: list[tuple[float, int]]) -> float | None:
        # `latency` ranks on several numbers (latency_key); its one stored
        # number is the p95.
        if obj["objective"] in ("p95_ms", "latency", "targets"):
            return rules.weighted_percentile(xs, 0.95)
        return round(sum(ms * c for ms, c in xs), 1)

    slow = obj.get("slow_query_ms") or SLOW_QUERY_MS
    runs = sum(c for _, c in before) or 1

    def slow_share(xs: list[tuple[float, int]]) -> float:
        return round(sum(c for ms, c in xs if ms > slow) / runs, 4)

    band = obj.get("latency_band") or 0.0

    # One build of each table: about one pass over the base, as the slowest
    # live query on it, scaled by what a check measured (`build_factor`, 1
    # until calibrated). A source with no timed query has an unknown build
    # time, never 0 ms, and so does every total that adds it up. A stored copy reads its whole source
    # (`source_bytes`); a rollup about the most any one query on its source
    # read; a check's measured bytes beat both.
    builds = []
    stored_bytes = lake_stored = 0.0
    # Tables whose stored size nothing says: a sum without them is not the
    # whole, so the stored bytes and their price are unknown, never 0.
    size_unknown = 0
    for t in serving:
        on = [r for r in rows if (r.get("shape") or {}).get("sourceName") == t["source"]]
        timed = [r["median_ms"] for r in on if r.get("median_ms") is not None]
        ms = max(timed) * (obj.get("build_factor") or 1.0) if timed else None
        # Only the bytes a query reported: a null is "not reported" (say, a
        # host too old to report them), and then this guess is unknown, not 0.
        most = max((r["query_cost_bytes"] for r in on
                    if isinstance(r.get("query_cost_bytes"), (int, float))), default=None)
        full = ((obj.get("source_bytes") or {}).get(t["source"])
                if t["kind"] in ("materialized", extracts.KIND) else None)
        if not on and t.get("answers"):
            # A new source nothing reads yet: the queries it replaces stand in for the ones on it.
            its = [r for r in rows if r["qid"] in t["answers"]]
            ms = max((r["median_ms"] for r in its if r.get("median_ms") is not None), default=None)
            ms = None if ms is None else ms * (obj.get("build_factor") or 1.0)
            most = max((r["query_cost_bytes"] for r in its
                        if isinstance(r.get("query_cost_bytes"), (int, float))), default=None)
        # Best first: what a real build read (a check measured it), a
        # BigQuery dry run of the build's own query, the server's buildCost
        # fact (the sizes of the tables it reads: an upper bound), the
        # source's whole size, then the largest query on the source (too low).
        tried = [((obj.get("build_bytes") or {}).get(t.get("name") or t["source"]), "measured"),
                 (t.get("dry_run_build_bytes"), dry_run_bytes.DRY_RUN),
                 (t.get("build_bytes"), "summary fact"), (full, "source_bytes"),
                 (most, LARGEST_QUERY if on else LARGEST_REPLACED)]
        got, basis = next(((b, how) for b, how in tried if b is not None), (None, None))
        # A hand-written table (a model change's) says its own build cost: no
        # query on its source exists before the change.
        builds.append({"ms": t["build_ms"] if t.get("build_ms") is not None else ms,
                       "ms_given": t.get("build_ms") is not None,
                       "bytes": got, "bytes_basis": basis or "unknown",
                       **build_bounds(t, got, basis, most, rows, obj),
                       "table": table_name(t), "kind": t["kind"], "source": t["source"],
                       "grain": ",".join(t.get("grain") or []),
                       "location": table_location(t, obj)})
        size = table_bytes(t, obj)
        if size is None:
            size_unknown += 1
            continue
        stored_bytes += size
        lake_stored += size if table_location(t, obj) == LAKE else 0.0
    untimed = sorted({b["source"] for b in builds if b["ms"] is None})
    build = None if untimed else sum(b["ms"] for b in builds)
    stale = obj["max_staleness_hours"]
    # Builds a day to keep the data within max_staleness_hours: whole builds
    # when the limit is under a day, a fraction (one a week is 1/7) above it.
    # With per-domain targets each table refreshes as often as the
    # freshness of the domain it serves (its source) needs.
    per_day = domains.refreshes_per_day(stale)
    for b in builds:
        b["per_day"] = (domains.refreshes_per_day(domains.target(obj["targets"], b["source"])[0])
                        if obj.get("targets") else per_day)
    if builds:
        per_day = max(b["per_day"] for b in builds)
    build_day = None if build is None else round(sum(b["ms"] * b["per_day"] for b in builds), 1)
    # The lake writes each table it stores for as long as its build runs, and
    # answers from it; the warehouse runs every build's query either way.
    lake_ms = [b["ms"] * b["per_day"] if b["ms"] is not None else None
               for b in builds if b["location"] == LAKE]
    lake_build_day = None if None in lake_ms else round(sum(lake_ms), 1)
    warehouse = live + table_reads
    unit = costmodel.measured_in(obj, warehouse)
    wh_usd, wh_how = costmodel.warehouse_usd(obj, warehouse, builds, per_day)
    wh_low, wh_high = costmodel.warehouse_bounds(obj, warehouse, builds, per_day)
    cr_compute, cr_storage = costmodel.lake_usd(obj, lake_read_ms, lake_build_day,
                                                    None if size_unknown else lake_stored)
    wh_storage = costmodel.storage_usd(obj, None if size_unknown else stored_bytes - lake_stored,
                                       "usd_per_gb_month")
    parts = (wh_usd, cr_compute, cr_storage, wh_storage)
    usd = None if any(x is None for x in parts) else round(sum(parts), 6)
    # The same day at the two ends of every range: the time of a table read, the bytes of a build or a read of
    # a table, the size of a table.
    wide = None if size_unknown else sum(table_bytes_most(t, obj) for t in serving if table_location(t, obj) != LAKE)
    wide_lake = None if size_unknown else sum(table_bytes_most(t, obj) for t in serving if table_location(t, obj) == LAKE)
    ends = {}
    for end, wh, ms, stores, stores_lake in (
            ("low", wh_low, lake_low, None if size_unknown else stored_bytes - lake_stored,
             None if size_unknown else lake_stored), ("high", wh_high, lake_high, wide, wide_lake)):
        got = (wh, *costmodel.lake_usd(obj, ms, lake_build_day, stores_lake),
               costmodel.storage_usd(obj, stores, "usd_per_gb_month"))
        ends[end] = None if any(x is None for x in got) else round(sum(got), 6)
    # What the known parts cost, when some part has no price: a minimum, the
    # rest adds to it (costmodel.least_usd). Each part leaves out what it
    # does not know: the bytes, or on a bill by time the times.
    need = "bytes" if costmodel.billing(obj) == "bytes" else "ms"
    usd_known = usd if usd is not None else round(sum(x or 0.0 for x in (
        costmodel.warehouse_usd(obj, [q for q in warehouse if q[need] is not None],
                                [b for b in builds if b[need] is not None], per_day)[0],
        *costmodel.lake_usd(obj, lake_read_ms or 0.0, sum(x for x in lake_ms if x is not None), lake_stored),
        costmodel.storage_usd(obj, stored_bytes - lake_stored, "usd_per_gb_month"))), 6)
    # Bytes a day, None when any query or build it adds up did not report
    # its bytes: a sum missing some would read as the whole. Then
    # `bytes_unreported` counts what was missing.
    bytes_unreported = (sum(1 for q in warehouse if q["bytes"] is None)
                        + sum(1 for b in builds if b["bytes"] is None))

    def whole(x: float | None) -> int | None:
        return None if x is None else round(x)
    # Each part of the warehouse's day at its low and its high, in bytes and in time.
    cost_parts = {name: {f"{what}_{end}": whole(of(costmodel.bound(qs, end), costmodel.bound(ts, end)))
                         for end in ("low", "high")
                         for what, of in (("bytes", lambda q, t: costmodel.day_bytes(obj, q, t, per_day)),
                                          ("ms", lambda q, t: costmodel.day_ms(q, t, per_day)))}
                  for name, qs, ts in (("live", live, []), ("reads", table_reads, []), ("builds", [], builds))}
    cost = {"usd_per_day": usd, "usd_per_day_low": ends["low"], "usd_per_day_high": ends["high"],
            "warehouse_bytes_per_day": whole(costmodel.day_bytes(obj, warehouse, builds, per_day)),
            "warehouse_ms_per_day": costmodel.day_ms(warehouse, builds, per_day),
            **{f"warehouse_{what}_per_day_{end}": None if None in (xs := [p[f"{what}_{end}"] for p in cost_parts.values()])
               else sum(xs) for what in ("bytes", "ms") for end in ("low", "high")},
            "cost_unit": unit, "cost_method": wh_how,
            # Each part whose dollars are unknown, and why.
            "cost_unknown": wh_how if wh_how == costmodel.NOT_BY_SECONDS else "; ".join(filter(None, (
                wh_usd is None and wh_how,
                cr_compute is None and ("a build's time is unknown" if lake_build_day is None else
                                        "lake_usd_per_compute_hour is unset"),
                None in (cr_storage, wh_storage) and (
                    "a table's stored size is unknown: count its rows with simulate --count-rows" if size_unknown else
                    "the storage price is unset: usd_per_gb_month or lake_usd_per_gb_month")))) or None,
            "lake": bool(lake_read_ms or any(b["location"] == LAKE for b in builds))}
    build_only, _ = costmodel.warehouse_usd({**obj, "free_tib_per_month": None}, [], builds, per_day)
    lake_build_usd = costmodel.lake_usd(obj, 0, lake_build_day, 0)[0]
    # In bytes BigQuery scans (not bills): queries still run in the
    # warehouse, and builds. None when any count is unknown.
    live_scan = (None if any(q["bytes"] is None for q in warehouse)
                 else round(sum(q["bytes"] * q["count"] * (1 - q["cache"]) for q in warehouse)))
    build_scan = (None if any(b["bytes"] is None for b in builds)
                  else round(sum(b["bytes"] * b["per_day"] for b in builds)))
    base_scan = live_scan if label == "baseline" else obj.get("baseline_live_bytes")
    scan_ratio = (round((live_scan + build_scan) / base_scan, 4)
                  if live_scan is not None and build_scan is not None and base_scan else None)
    why_not = []
    # The builds whose time is known, a day: all of them, or a floor when
    # some are unknown. Over the budget either way refuses the option; an
    # unknown part neither passes nor fails it, and the option names it
    # (`build_untimed`) so the report can say the check is incomplete.
    known_day = round(sum(b["ms"] * b["per_day"] for b in builds if b["ms"] is not None), 1)
    if obj["max_build_ms_per_day"] and known_day > obj["max_build_ms_per_day"]:
        why_not.append(f"its builds take {'at least ' if untimed else ''}{span(known_day)} of warehouse time "
                       f"a day ({span(known_day / per_day)} a refresh, {per_day:g} a day), over the daily "
                       f"build budget of {span(obj['max_build_ms_per_day'])} (max_build_ms_per_day)")
    checks = costmodel.cost_checks(cost, obj, obj.get("baseline_cost") or cost)
    # The model as it is breaks a limit only when its cost is known to: an option is what a limit rules out for
    # not being checkable.
    why_not += [c["why"] for c in checks if c["why"] and (tables or c["status"] == costmodel.OVER)]
    limit = obj.get("max_query_ms")
    over = [p["qid"] for p in preds if limit and p["predicted_ms"] > limit]
    query_over_by = sum(p["predicted_ms"] / limit - 1 for p in preds if p["qid"] in over) if over else 0.0
    if over:
        why_not.append(f"{len(over)} quer{'y' if len(over) == 1 else 'ies'} still over "
                       f"max_query_ms: {', '.join(over[:5])}")
    why_not += [f"a stored copy of {t['source']} is refused: {t['source']} extends {p_}, which the "
                f"model reads from an extract ({upstream_code(p_, obj)})" for t, p_ in over_stored]
    why_not += sorted({w for _, w in refused_readers})
    if failing:
        why_not.append(f"{len(failing)} quer{'y' if len(failing) == 1 else 'ies'} would fail, never run "
                       f"live, under its extracts: {', '.join(failing[:5])}")
    have = {t.get("name") for t in tables}
    missing = sorted({r for t in tables for r in t.get("requires") or [] if r not in have})
    if missing:
        # A rollup stacked on a stored source cannot be built without it.
        why_not.append(f"needs {', '.join(missing)}, which this option does not build")
    if tables and not serving:
        why_not.append("no table would serve: " + "; ".join(
            f"{t.get('verdict_message') or t.get('verdict')}" for t in tables)[:500])
    # Each domain's targets (domains.py): reported always, and a limit an
    # option must meet under the `targets` objective.
    by_domain = (domains.check(rows, preds, builds, obj["targets"], set(obj.get("reports") or ()))
                 if obj.get("targets") else [])
    if obj["objective"] == "targets":
        why_not += domains.misses(by_domain)
    blind = sum(bool(p["cannot_tell"]) for p in preds)
    pays, all_pay = pays_for_itself(builds, table_reads + lake_reads, unit, per_day, obj)
    option = {
        "option": label,
        "kind": ",".join(sorted({t["kind"] for t in tables})) or "none",
        "source": ",".join(sorted({t["source"] for t in tables})),
        "grain": "; ".join(",".join(t.get("grain") or []) for t in tables if t["kind"] == "rollup"),
        "measures": "; ".join(",".join(t.get("measures") or []) for t in tables if t["kind"] == "rollup"),
        "tier": ",".join(sorted({t.get("tier") or "hand" for t in tables})) or "baseline",
        "tables": tables,
        # Where each table lives, so it is priced there (table_location).
        "locations": {table_name(t): table_location(t, obj) for t in tables},
        "builds": builds,
        "covered": sum(1 for p in preds if p["covered"]),
        "objective_before": objective_value(before),
        "objective_after": objective_value(after),
        "objective_low": objective_value(low),
        "objective_high": objective_value(high),
        # What a person feels, each query counted as often as it runs: the
        # typical query, the slowest 5%, and the share over `slow_query_ms`.
        "p50_before_ms": rules.weighted_percentile(before, 0.5),
        "p50_after_ms": rules.weighted_percentile(after, 0.5),
        "p95_before_ms": rules.weighted_percentile(before, 0.95),
        "p95_after_ms": rules.weighted_percentile(after, 0.95),
        "slow_share_before": slow_share(before),
        "slow_share_after": slow_share(after),
        "slow_query_ms": slow,
        # Runs a day over slow_query_ms, unrounded: what a table must lower
        # to earn its place in the fastest set (earns).
        "slow_runs_before": sum(c for ms, c in before if ms > slow),
        "slow_runs_after": sum(c for ms, c in after if ms > slow),
        # Each surface the workload names: its p95, slow share and open time.
        "surfaces": surface_rows(rows, preds, obj),
        "mean_after_ms": round(sum(ms * c for ms, c in after) / runs, 1),
        # Queries forecast faster by more than the noise band; None when there
        # is none and a query a table answers has no forecast, which is not
        # "0 faster".
        "faster_queries": sum(1 for p in preds if p["predicted_ms"] < p["before_ms"] * (1 - band))
                          or (None if blind else 0),
        "saved_ms_per_day": round(saved, 1),
        # Building is a limit (max_build_ms_per_day), never subtracted from
        # the time saved: one build a day serves every run of every query.
        "build_ms": None if build is None else round(build, 1),
        # Sources with no timed query, whose build time is unknown.
        "build_untimed": untimed,
        "refreshes_per_day": per_day,
        "build_ms_per_day": build_day,
        "max_build_ms_per_day": obj["max_build_ms_per_day"],
        # Time a day in the warehouse, serving and building: the solver's
        # tie-break when no price is set, and a fixed-cost database's load.
        # A read the lake answers is not the warehouse's time; every build's
        # query runs in the warehouse wherever its table lives.
        # A run its result cache answers takes none of it, as in the bounds below.
        "warehouse_ms_per_day": None if cost["warehouse_ms_per_day"] is None else round(cost["warehouse_ms_per_day"], 1),
        "warehouse_bytes_per_day": cost["warehouse_bytes_per_day"],
        # Whether that is what the replay's queries reported, holds a dry run's estimate, or is a forecast.
        "warehouse_bytes_basis": (None if cost["warehouse_bytes_per_day"] is None else "predicted" if serving else
                                  "measured" if all(p["bytes_basis"] == "reported" for p in preds
                                                    if p["ran_on"] == WAREHOUSE) else "estimated"),
        **{k: cost[k] for k in cost if k.endswith(("_low", "_high"))},
        "cost_unit": unit, "cost_parts": cost_parts,
        # What the lake does is in no warehouse byte or second.
        "lake": cost["lake"],
        # Whether each table's reads pay for its builds (pays_for_itself): reported, never a reason to refuse one.
        "break_even": pays, **all_pay,
        # Each cost limit that is set, and how this option stands against it (costmodel.cost_checks).
        "limits": checks,
        # By how much its queries are over max_query_ms, summed as shares of it.
        "query_over_by": round(query_over_by, 4),
        "build_bytes": (None if any(b["bytes"] is None for b in builds)
                        else round(sum(b["bytes"] for b in builds))),
        "bytes_unreported": bytes_unreported,
        # What the apps show: physical units, no money.
        "live_bytes_per_day": live_scan,
        "build_bytes_per_day": build_scan,
        "lake_compute_seconds_per_day": (None if lake_build_day is None
                                         else round((lake_read_ms + lake_build_day) / 1000, 3)),
        "queries_failing": len(failing),
        # Forecast stored reads no replay checked against a built table.
        "collation_unknown": sum(1 for p in preds if p["collation"] == "unknown"),
        "queries_served_live": sum(1 for p in preds if p["ran_on"] == WAREHOUSE and not p["covered"]),
        "scan_ratio": scan_ratio,
        "stored_bytes_basis": "; ".join(sorted({stored_basis(t, obj) for t in serving})) or None,
        # Where each byte count came from: `reported` by the query when it
        # ran, a BigQuery `dry_run`, a table's size, or a guess for a build.
        "bytes_basis": {
            "queries": count_by(p["bytes_basis"] or "unknown" for p in preds if p["ran_on"] == WAREHOUSE),
            "builds": count_by(b["bytes_basis"] or "unknown" for b in builds)},
        "build_usd_per_day": None if build_only is None or lake_build_usd is None else round(
            build_only + lake_build_usd, 4),
        "storage_usd_per_day": (None if cr_storage is None or wh_storage is None
                                else round(cr_storage + wh_storage, 4) if stored_bytes else None),
        "stored_bytes": None if size_unknown else round(stored_bytes) if stored_bytes else None,
        # Tables whose stored size is unknown: stored_bytes is null when any is.
        "stored_bytes_unreported": size_unknown,
        "staleness_hours": round(24 / per_day, 2),
        "usd_per_day": usd, "usd_known_per_day": usd_known,
        # `list_price` when a warehouse price came from public list prices
        # (costmodel.with_list_prices), `price_card` when the set gave them all.
        "price_basis": obj.get("price_basis"),
        "warehouse_usd_per_day": None if wh_usd is None else round(wh_usd, 4),
        # None when the lake does work and lake_usd_per_compute_hour is
        # unset: unknown, never $0.
        "lake_usd_per_day": None if cr_compute is None else round(cr_compute, 4),
        "cost_method": wh_how, "cost_unknown": cost["cost_unknown"],
        "feasible": not why_not,
        # Listed for the conductor to see, never picked: a dollar budget is
        # set and this option's cost is unknown.
        "unpriced": bool(tables and any(c["status"] == costmodel.CANNOT_CHECK for c in checks)),
        "why_not": "; ".join(why_not) or None,
        # What no further table can fix (a budget, a conflict, a missing base);
        # a query still over max_query_ms may be fixed by adding one.
        "blocked": [w for w in why_not if "max_query_ms" not in w and not w.startswith("domain ")],
        "domains": by_domain,
        # What is missing to forecast the queries whose table has no forecast: their time above is today's, which is
        # not a gain of nothing. `queries` of them, of `covered`.
        "cannot_tell": ({"queries": blind,
                         "missing": sorted({p["cannot_tell"] for p in preds if p["cannot_tell"]})}
                        if blind else None),
    }
    option.update(tradeoff(option, serving, preds, obj))
    return option, preds


def today_of(base: dict[str, Any]) -> dict[str, Any]:
    """What a share of today's cost (`max_cost_vs_baseline`) is a share of: the
    baseline option's day, at both ends of its range."""
    return {k: base[k] for k in base if k.startswith(("usd_per_day", "warehouse_bytes_per_day", "warehouse_ms_per_day"))}


def pays_for_itself(builds: list[dict[str, Any]], reads: list[dict[str, Any]], unit: str, per_day: float,
                    obj: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """How many reads between two refreshes pay for one build
    (costmodel.break_even), low to high, beside how many there are: for each
    table, and for the whole option. In `unit`, bytes or time. `reads` are the
    runs a table answers: `count` a day, `today` (what one live run costs now)
    and its own cost, which is none in the warehouse when the lake answers it.
    How many reads there are is said only when a log counted them (`logged`):
    a count someone typed says nothing about how often people ask."""
    def one(e: dict[str, Any], end: str = "") -> float | None:
        x = e.get(f"{unit}{end}", e.get(unit))
        return costmodel.billed_bytes(x, obj, e.get("tables") or 1) if unit == "bytes" else x

    def even(build: tuple[float | None, float | None], mine: list[dict[str, Any]], a_day: float) -> dict[str, Any]:
        runs = sum(q["count"] for q in mine)

        def mean(of: Any) -> float | None:
            xs = [(of(q), q["count"]) for q in mine]
            return None if not runs or any(x is None for x, _ in xs) else sum(x * n for x, n in xs) / runs

        def live(q: dict[str, Any]) -> float | None:
            x = one(q["today"])
            return None if x is None else x * (1 - q["today"]["cache"])
        low, high = (mean(lambda q, e=e: one(q, e) if unit in q else 0.0) for e in ("_low", "_high"))
        need = costmodel.break_even(build, mean(live), (low, high))
        # The log's own rate: `count` may leave out runs of a test suite, or be set by hand.
        rate = (sum(q["logged"]["runs"] / q["logged"]["days"] for q in mine)
                if mine and all((q.get("logged") or {}).get("days") for q in mine) else None)
        counted = rate / a_day if rate is not None and a_day else None
        never = need[0] == math.inf
        return {"reads_per_day": None if counted is None else round(rate, 4),
                "reads_per_refresh": None if counted is None else round(counted, 4),
                "break_even_reads_per_refresh_low": None if never or need[0] is None else round(need[0], 4),
                "break_even_reads_per_refresh_high": None if never or need[1] is None else round(need[1], 4),
                "pays_for_builds": "never" if never else costmodel.pays(counted, need)}
    each = [{"table": b["table"], "source": b["source"], "kind": b["kind"], "unit": unit,
             "queries": sum(1 for q in reads if q["table"] == b["table"]), "refreshes_per_day": b["per_day"],
             **even((one(b, "_low"), one(b, "_high")), [q for q in reads if q["table"] == b["table"]], b["per_day"])}
            for b in builds]
    ends = [None if any(one(b, e) is None for b in builds) else sum(one(b, e) * b["per_day"] for b in builds) / per_day
            for e in ("_low", "_high")] if builds and per_day else [None, None]
    whole = even((ends[0], ends[1]), reads, per_day)
    return each, {k: whole[k] for k in ("reads_per_refresh", "break_even_reads_per_refresh_low",
                                        "break_even_reads_per_refresh_high", "pays_for_builds")}


def surface_rows(rows: list[dict[str, Any]], preds: list[dict[str, Any]],
                 obj: dict[str, Any]) -> list[dict[str, Any]] | None:
    """Per surface the workload names (domains.surfaces_of: a replay's
    `surfaces`, a workload line's `surface`): its queries and runs, its p95
    and the share of its runs over `slow_query_ms`, today and forecast, and
    its open time if its queries load together as one page (domains.load_ms:
    a sum on the package's own DuckDB, waves on parallel slots on a
    warehouse). None when no query names a surface."""
    named = {str(r["qid"]): domains.surfaces_of(r) for r in rows}
    if not any(named.values()):
        return None
    slow = obj.get("slow_query_ms") or SLOW_QUERY_MS
    s = obj.get("targets") or {}
    by: dict[str, dict[str, list[Any]]] = {}
    for p in preds:
        for name, n in (named.get(str(p["qid"])) or {}).items():
            x = by.setdefault(name, {"before": [], "after": [], "tiles_before": [], "tiles_after": []})
            where = "lake" if p.get("ran_on") == LAKE else "warehouse"
            x["before"].append((p["before_ms"], n))
            x["after"].append((p["predicted_ms"], n))
            x["tiles_before"].append((p["before_ms"], "warehouse"))
            x["tiles_after"].append((p["predicted_ms"], where))
    out = []
    for name, x in sorted(by.items()):
        runs = sum(c for _, c in x["before"]) or 1
        out.append({"surface": name, "queries": len(x["before"]), "runs": sum(c for _, c in x["before"]),
                    "p95_before_ms": rules.weighted_percentile(x["before"], 0.95),
                    "p95_after_ms": rules.weighted_percentile(x["after"], 0.95),
                    "slow_share_before": round(sum(c for ms, c in x["before"] if ms > slow) / runs, 4),
                    "slow_share_after": round(sum(c for ms, c in x["after"] if ms > slow) / runs, 4),
                    "open_before_ms": round(domains.load_ms(x["tiles_before"], s), 1),
                    "open_after_ms": round(domains.load_ms(x["tiles_after"], s), 1),
                    "open_basis": domains.load_basis(s)})
    return out


def tradeoff(option: dict[str, Any], serving: list[dict[str, Any]],
             preds: list[dict[str, Any]], obj: dict[str, Any]) -> dict[str, Any]:
    """The design's tradeoff columns for one option, and how each number in
    the option is known: `exact`, `predicted` (with `band` where there is
    one) or `not_knowable_locally`, each with its `method`."""
    covered = [p for p in preds if p["covered"]]
    cov = ("exact" if all(t.get("coverage_basis") == "exact" for t in serving)
           else "predicted")
    cov_method = ("the router's choice in a replay under simulated materialization"
                  if cov == "exact" else "the router's grain rule on each query's shape")
    rows_known = [t.get("rows") for t in serving]
    rows = sum(rows_known) if serving and all(r is not None for r in rows_known) else None
    def one_rows_basis(t: dict[str, Any]) -> str:
        if t.get("rows_basis"):
            return t["rows_basis"]          # a summary fact says how it knows
        return "exact" if str(t.get("rows_method") or "").startswith("counted") else "predicted"
    order = ("not_knowable_locally", "predicted", "exact")
    rows_basis = ("not_knowable_locally" if serving and rows is None else
                  min((one_rows_basis(t) for t in serving), key=order.index, default="exact"))
    # The bytes a build reads are an upper bound when the server's buildCost
    # fact said so, or for a stored copy whose source size is set.
    upper = all(t.get("build_bytes_basis") or (
        t["kind"] == "materialized" and (obj.get("source_bytes") or {}).get(t["source"]) is not None)
        for t in serving)
    shape = any(t.get("model_change") for t in serving)
    b: dict[str, Any] = {
        "covered": {"basis": cov, "method": cov_method},
        "objective_before": {"basis": "exact", "method": "measured in the replay"},
        "objective_after": {"basis": "predicted", "method": "forecast table reads (costmodel)",
                            "band": [option["objective_low"], option["objective_high"]]},
        "saved_ms_per_day": {"basis": "predicted", "method": "measured live time less forecast reads, by count"},
        "net_ms_per_day": {"basis": "predicted", "method": "time saved less build time a day"},
        "build_ms": {"basis": "predicted",
                     "method": ("calibrated build_factor" if obj.get("calibratedFrom")
                                else "about the slowest live query on the source")},
        "build_ms_per_day": {"basis": "predicted", "method": "build time by refreshes a day"},
        "build_bytes": ({"basis": "predicted", "method": "a BigQuery dry run of each build's query"}
                        if serving and all(b.get("bytes_basis") == dry_run_bytes.DRY_RUN
                                           for b in option["builds"])
                        else {"basis": "predicted", "method": "bytes the build reads, an upper bound",
                              "band": [None, option["build_bytes"]]} if serving and upper
                        else {"basis": "predicted", "method": "about the largest query on the source"}),
        "refreshes_per_day": {"basis": "predicted", "method": "from max_staleness_hours"},
        "staleness_hours": {"basis": "predicted", "method": "from max_staleness_hours"},
        "freshness": {"basis": "not_knowable_locally",
                      "method": "depends on the host's build times"},
        "rows": {"basis": rows_basis, "method": ("counted, or a fact read off a table"
                                                 if rows_basis == "exact"
                                                 else "the server's predicted rowCount, or not counted")},
        "stored_bytes": {"basis": "predicted" if option.get("stored_bytes") else "not_knowable_locally",
                         "method": "a stored copy's source_bytes, else rows x 8 bytes a column"},
        **{k: {"basis": "predicted", "method": option.get("cost_method") or "[performance] prices"}
           for k in ("usd_per_day", "warehouse_usd_per_day", "lake_usd_per_day",
                     "build_usd_per_day", "storage_usd_per_day", "warehouse_ms_per_day",
                     "warehouse_bytes_per_day")},
    }
    if not serving:
        b["covered"] = {"basis": "exact", "method": "no table added"}
    return {
        "queries_served": option["covered"],
        "runs_served": sum(p.get("count") or 1 for p in covered),
        "coverage_basis": b["covered"]["basis"],
        "rows": rows,
        "rows_basis": rows_basis if serving else None,
        "size_basis": b["stored_bytes"]["basis"] if serving else None,
        "build_basis": "predicted" if serving else None,
        "build_bytes_high": option["build_bytes"] if serving and upper else None,
        "objective_basis": "predicted" if serving else "exact",
        "freshness_basis": "not_knowable_locally" if serving else None,
        "changes_shape": shape,
        "basis_detail": b,
        "basis": "; ".join(f"{k}:{v['basis']}" + (f"[{v['band'][0]}..{v['band'][1]}]"
                                                  if v.get("band") else "")
                           for k, v in b.items()),
    }


# A query a person waits for, when a hand-built objective names no
# slow_query_ms: eval.toml's own default, read from config, never retyped.
SLOW_QUERY_MS = config.BUILTIN[("performance", "slow_query_ms")]


def unknown_last(x: float | None) -> float:
    """A sort key that puts an unknown amount after every known one."""
    return math.inf if x is None else x


def span(ms: float | None) -> str:
    """A length of time in the unit a person would say it in."""
    if ms is None:
        return "unknown"
    if ms < 1000:
        return f"{ms:g} ms"
    s = ms / 1000
    if s < 120:
        return f"{s:.3g} s"
    return f"{s / 60:.3g} min" if s < 7200 else f"{s / 3600:.3g} h"


def price_basis_lines(o: dict[str, Any]) -> list[str]:
    """The report's line saying where the warehouse prices came from."""
    if o.get("price_basis") == "list_price":
        return [f"price basis: list_price: {(o.get('list_priced') or '').replace(',', ', ')} from public "
                f"list prices (BigQuery on demand), an estimate; set them in [performance] to use your own"]
    if o.get("price_basis") == "price_card":
        return ["price basis: price_card: every warehouse price from [performance]"]
    if o.get("not_priced"):
        return [f"price basis: none: {o['not_priced']}, so every dollar field is empty; set "
                f"[performance] prices to price it"]
    return []


# What the `latency` objective lowers, most important first: the share of
# runs over `slow_query_ms`, the p95, the p50. latency_key reads them in this
# order; the report's goal line and the app's Options card (rules.json) say it.
LATENCY_AIMS = ("slow_share", "p95", "p50")


def latency_key(o: dict[str, Any]) -> tuple[float, float, float, float]:
    """What the `latency` objective lowers, LATENCY_AIMS in order, then the
    mean (so a table that speeds up a query between the two percentiles
    still counts)."""
    inf = math.inf
    after = {"slow_share": o["slow_share_after"],
             "p95": o["p95_after_ms"] if o["p95_after_ms"] is not None else inf,
             "p50": o["p50_after_ms"] if o["p50_after_ms"] is not None else inf}
    return (*(after[k] for k in LATENCY_AIMS), o["mean_after_ms"])


def option_label(t: dict[str, Any]) -> str:
    """The name of the option that adds `t` alone: its kind, source and
    grain, or for a stored result its own name (several share a source)."""
    if t.get("kind") == "answer":
        return "answer-" + re.sub(r"[^\w.]+", "-", costmodel.short_name(str(t.get("name") or t["source"]))).strip("-")
    return f"{t['kind']}-{costmodel.short_name(str(t['source']))}-{'-'.join(t.get('grain') or []) or 'all'}"


# A table in the fastest set must earn its place: without it, some run is
# back over slow_query_ms, the objective is worse by more than min_table_gain,
# or the workload loses at least this much query time a day.
MIN_TABLE_SAVED_MS_PER_DAY = 10_000.0


def gain_band(obj: dict[str, Any]) -> float:
    """The share a table's gain must clear: `min_table_gain`. Its own number,
    not the keep rule's `latency_band`: widening that band for a noisy
    machine must not take useful tables out of `fastest`."""
    value = obj.get("min_table_gain")
    return float(config.BUILTIN[("performance", "min_table_gain")] if value is None else value)


def earns(with_: dict[str, Any], without: dict[str, Any], obj: dict[str, Any]) -> bool:
    """Whether a table earns its place in a set: `with_` is the set scored,
    `without` the same set less that table. It does when dropping it leaves
    the set infeasible (another table needs it), puts some run back over
    `slow_query_ms`, makes the objective worse by more than the noise band
    (gain_band), or loses at least `min_table_saved_ms_per_day` of query time
    a day (default MIN_TABLE_SAVED_MS_PER_DAY)."""
    if not without["feasible"]:
        return True
    if (without.get("slow_runs_after") or 0) > (with_.get("slow_runs_after") or 0):
        return True
    a, b = with_["objective_after"], without["objective_after"]
    if a is not None and b is not None and b > a * (1 + gain_band(obj)):
        return True
    floor = obj.get("min_table_saved_ms_per_day")
    floor = MIN_TABLE_SAVED_MS_PER_DAY if floor is None else float(floor)
    return (with_["saved_ms_per_day"] - without["saved_ms_per_day"]) >= floor


def dominates(q: dict[str, Any], p: dict[str, Any]) -> bool:
    """Whether point q is at least as good as p on every dimension of the
    Pareto front (pareto_front)."""
    return (all(a <= b for a, b in zip(q["key"], p["key"]))
            and q["tables"] <= p["tables"] and q["build"] <= p["build"])

EXACT_LIMIT = 12   # candidates tried in every combination: 4,096 scorings, a few seconds on 70 queries


def choose(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
           obj: dict[str, Any], goal: str = "fastest",
           archive: dict[str, Any] | None = None,
           pool: dict[frozenset[int], list[dict[str, Any]]] | None = None) -> tuple[list[dict[str, Any]], str]:
    """The set of tables that makes the workload fastest, and how it was found.

    `pool` is every set scored for this simulation, by the ids of its tables:
    each search adds its own. The cheapest is ordered once over all of them
    that are allowed (within the limits, and made of candidates), in the exact
    and the greedy search alike, so no dearer set is named beside a cheaper
    one that was scored.

    Fastest is the objective: `latency` (latency_key: the share of runs over
    `slow_query_ms`, then the p95, the p50 and the mean; between two sets
    equally fast, fewer tables and then less build time win), `weighted_ms`
    (each query's time by how often it runs) or `p95_ms`. Under `latency` a
    table is a candidate only when it is forecast to make some query faster
    by more than the noise band. Cost is a limit, not the goal: a set must meet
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
    live = [r for r in rows if rules.kind(r) == rules.LIVE]
    # A large table no replay has measured is shown as its own option but
    # never picked: its read time is a guess (costmodel.read_forecast). A
    # table that changes the model (a new source the queries are rewritten
    # to read) is never picked unless `allow_model_changes`: it can change
    # what the agent finds and so how well it answers.
    allow = obj.get("allow_model_changes")
    band = obj.get("latency_band") or 0.0
    left_out: dict[str, str] = {}
    could: dict[str, set[Any]] = {}     # the queries each table left out answers

    def candidate(t: dict[str, Any]) -> bool:
        mine = [r for r in live if covers(t, r)[0]]
        reads = [costmodel.read_forecast(t, r, obj) for r in mine]
        why = ("a model change, and allow_model_changes is off"
               if t.get("model_change") and not allow and not t.get("stored_result")
               else "answers no live query" if not mine
               else "large and unmeasured, so its read time is a guess"
               if costmodel.unmeasured_large(t, mine, obj)
               else None
               if obj["objective"] != "latency" or any(
                   f["ms"] < r["median_ms"] * (1 - band) for f, r in zip(reads, mine))
               else "its read time is not known for every query it answers, and it makes none of the others faster "
                    "by more than the noise band"
               if any(f.get("cannot_tell") for f in reads)
               else "makes no query faster by more than the noise band")
        if why:
            name = costmodel.candidate_name(t)
            left_out[name] = why
            could[name] = {r["qid"] for r in mine}
        return why is None
    useful = [t for t in tables if candidate(t)]
    if archive is not None:
        archive["left_out"] = left_out
    # A stored copy of a source the live queries read through a join answers
    # nothing itself, and is what lets a stored copy of the joining source
    # answer them.
    joined = {s for r in live for s in joined_sources(r, obj)}
    useful += [t for t in tables if t["kind"] == "materialized" and t["source"] in joined
               and t not in useful and (allow or t.get("stored_result") or not t.get("model_change"))
               and not costmodel.unmeasured_large(t, [], obj)]
    # A table another useful one is built on is useful too, answering nothing
    # itself.
    needed = {r for t in useful for r in t.get("requires") or []}
    useful += [t for t in tables if t.get("name") in needed and t not in useful]
    limit = obj.get("max_query_ms")
    if limit:
        stuck = [r["qid"] for r in rows if r["median_ms"] > limit
                 and rules.kind(r) == rules.LIVE
                 and not any(covers(t, r)[0] for t in useful)]
        if stuck:
            answers = {n: w for n, w in left_out.items() if could[n] & set(stuck)}
            return [], (f"no candidate table answers {', '.join(stuck[:5])}, which run over max_query_ms live: "
                        + ("a table left out of the search does: " + "; ".join(f"{n}: {w}" for n, w in answers.items())
                           if answers else "fix the query or the model, not a table"))

    # Every set scored, by the ids of its tables: the search's own record,
    # read again for each table's gain (earns) and for the Pareto front.
    seen: dict[frozenset[int], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    gate = goal == "fastest"   # the minimum gain per table holds for the fastest set

    def scored(ts: list[dict[str, Any]]) -> dict[str, Any]:
        ids = frozenset(id(t) for t in ts)
        if ids not in seen:
            seen[ids] = (score(rows, ts, obj, "x")[0], list(ts))
        return seen[ids][0]

    def ranked(sets: list[list[dict[str, Any]]]) -> list[tuple[Any, ...]]:
        """These sets' keys, lowest best, beside each other: a cost has a place only among others
        (costmodel.cost_order)."""
        os_ = [scored(ts) for ts in sets]
        afters: list[Any] = [latency_key(o) if obj["objective"] == "latency" else unknown_last(o["objective_after"])
                             for o in os_]
        # For the fastest, cost only breaks a tie, so it is ordered among the
        # sets that tie: a slower one has no say in which of them is cheaper.
        ties: dict[Any, list[int]] = {}
        for i, after in enumerate(afters):
            ties.setdefault(after if goal == "fastest" else None, []).append(i)
        places = {i: place for its in ties.values()
                  for i, place in zip(its, costmodel.cost_order([os_[i] for i in its]))}
        out: list[tuple[Any, ...]] = []
        for i, (ts, o, after) in enumerate(zip(sets, os_, afters)):
            spend: Any = places[i]
            if obj["objective"] == "latency":
                # Build time breaks a tie and is never traded for speed: it is a
                # limit (max_build_ms_per_day), checked by score().
                spend = (len(ts), unknown_last(o["build_ms_per_day"])) if goal == "fastest" else (spend, len(ts))
            # `cheapest` is the same search with the two keys swapped.
            # Two sets level on every number both have: the one whose cost can
            # be said. Never for the fastest under `latency`, which cost has no part in.
            unsaid = o["usd_per_day"] is None and not (obj["objective"] == "latency" and goal == "fastest")
            out.append((*((after, spend) if goal == "fastest" else (spend, after)), unsaid))
        return out

    def earned(ts: list[dict[str, Any]]) -> bool:
        # Every table in the set earns its place (earns); always so for the
        # cheapest, which never keeps a table it can drop.
        if not gate:
            return True
        o = scored(ts)
        return all(earns(o, scored([x for x in ts if x is not t]), obj) for t in ts)

    def affordable(o: dict[str, Any]) -> bool:
        # A step the greedy search may take: nothing it adds breaks a rule no
        # later table can fix. A missing base table is the exception, since
        # the next step can add it.
        return not [b for b in o["blocked"] if not b.startswith("needs ")]

    def record() -> None:
        # The Pareto front of every feasible set the search scored whose
        # tables each earn their place: no other is better on the objective,
        # the table count and the build time a day all at once.
        if archive is None:
            return
        def dims(o: dict[str, Any]) -> tuple[float, ...]:
            if obj["objective"] == "latency":
                return (unknown_last(o["slow_share_after"]), unknown_last(o["p95_after_ms"]))
            return (o["objective_after"] if o["objective_after"] is not None else math.inf,)
        # A snapshot: earned() scores sets, which adds to `seen`. It runs only
        # on a point no point already on the front dominates.
        pts = sorted(({"key": dims(o), "tables": len(ts),
                       "build": unknown_last(o["build_ms_per_day"]), "set": ts, "o": o}
                      for o, ts in list(seen.values()) if o["feasible"]),
                     key=lambda p_: (p_["key"], p_["tables"], p_["build"]))
        front: list[dict[str, Any]] = []
        for p_ in pts:
            if not any(dominates(q, p_) for q in front) and earned(p_["set"]):
                front.append(p_)
        archive["pareto"] = [pareto_point(p_["set"], p_["o"]) for p_ in front]
        archive["sets_scored"] = len(seen)

    def first() -> list[dict[str, Any]] | None:
        # The first in the order of the sets scored that may be picked: one
        # over a limit, or with a table that does not earn its place, has no
        # say in the others' order. All are ordered together, once.
        sets = [ts for o, ts in list(seen.values()) if o["feasible"] and earned(ts)]
        best = min(zip(ranked(sets), range(len(sets))), default=None)
        return None if best is None else sets[best[1]]

    def keep() -> None:
        if pool is not None:
            pool.update({ids: ts for ids, (_, ts) in seen.items()})

    if len(useful) <= EXACT_LIMIT:
        for mask in range(1 << len(useful)):
            scored([t for i, t in enumerate(useful) if mask >> i & 1])
        best = first()
        if best is None:
            return [], "no combination of the candidates meets every limit"
        if not useful:
            return [], ("no table is a candidate: " + "; ".join(f"{n}: {w}" for n, w in left_out.items())
                        if left_out else "no table to choose from")
        record()
        keep()
        return best, (f"exact: every combination of {len(useful)} candidates tried"
                      + ("" if not gate else "; every table chosen earns its place (min_table_saved_ms_per_day, "
                         "min_table_gain)" if best else "; no set whose tables each earn their place "
                         "(min_table_saved_ms_per_day, min_table_gain) beats the model as it is"))
    chosen: list[dict[str, Any]] = []
    improved = True
    # Each set the search has stood at: a cost's place depends on what it is beside, so stop at one seen before.
    stood: set[frozenset[int]] = set()
    while improved and frozenset(map(id, chosen)) not in stood:
        stood.add(frozenset(map(id, chosen)))
        improved = False
        # Add the table that improves the key most, among those that earn
        # their place in the set they join...
        while True:
            now_o = scored(chosen)
            more = [t for t in useful if t not in chosen and affordable(o := scored(chosen + [t]))
                    and (not gate or earns(o, now_o, obj))]
            now, *keys = ranked([chosen, *(chosen + [t] for t in more)])
            steps = [(key, t) for key, t in zip(keys, more) if key < now]
            if not steps:
                break
            chosen.append(min(steps, key=lambda s_: s_[0])[1])
        # ...then drop any table whose removal improves it, since an early
        # pick can stop paying once later ones answer its queries, or that no
        # longer earns its place. Repeat until neither helps.
        for t in list(chosen):
            rest = [x for x in chosen if x is not t]
            o, full_o = scored(rest), scored(chosen)
            key, full_key = ranked([rest, chosen])
            if ((o["feasible"] or not full_o["feasible"]) and key < full_key) or \
                    (gate and o["feasible"] and not earns(full_o, o, obj)):
                chosen = rest
                improved = True
    if goal == "cheapest":
        candidates = {id(t) for t in useful}
        for ids, ts in (pool or {}).items():
            if ids <= candidates:
                scored(ts)
        chosen = first() or []
    ok = scored(chosen)["feasible"]
    record()
    keep()
    return (chosen if ok else []), (f"greedy over {len(useful)} candidates: not proven the {goal}"
                                   + ("; every table chosen earns its place" if gate and ok else "")
                                   + (f"; the lowest cost of the {len(seen)} sets scored" if goal == "cheapest" and ok
                                      else "")
                                   + ("" if ok else "; it found none that meets every limit"))


def pareto_point(ts: list[dict[str, Any]], o: dict[str, Any]) -> dict[str, Any]:
    """One point of the Pareto front, as options.json keeps it."""
    return {"tables": [table_name(t) for t in ts], "table_count": len(ts),
            "slow_share_after": o["slow_share_after"], "p95_after_ms": o["p95_after_ms"],
            "p50_after_ms": o["p50_after_ms"], "mean_after_ms": o["mean_after_ms"],
            "objective_after": o["objective_after"], "build_ms_per_day": o["build_ms_per_day"],
            "saved_ms_per_day": o["saved_ms_per_day"], "feasible": o["feasible"]}


def options(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
            obj: dict[str, Any], candidate: bool) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The options a person chooses from, ranked by the objective (lowest
    first), feasible ones before the rest:

    - `baseline`: today, every query as it is answered now;
    - each table alone, every extract together (`all-extracts`), and every
      table together (`all`);
    - `fastest`: the lowest objective within every limit set;
    - `fastest-100`, `fastest-110`, `fastest-150`: the same, spending at most
      100%, 110% and 150% of today's cost, when no budget is set, so a person
      who has not said what speed is worth sees what each step buys;
    - `cheapest`: the lowest cost, which can be below today's. Under `latency`
      it is there to compare with, and never the pick.

    Under the `targets` objective (the default) `cheapest` is the pick: the
    cheapest set of tables that meets every domain's freshness and tail
    target (domains.py), with `fastest` beside it. When no set meets them,
    `closest` is the set that misses by least, and its `why_not` names each
    domain, tile, report or query that misses.

    Today's cost (`baseline_cost`) is what `max_cost_vs_baseline` is a share of."""
    base, _ = score(rows, [], obj, "baseline")
    obj = {**obj, "baseline_cost": today_of(base), "baseline_live_bytes": base["live_bytes_per_day"]}
    sets: list[tuple[str, list[dict[str, Any]], str | None]] = [("baseline", [], None)]
    if candidate:
        sets.append(("candidate", tables, None))
    else:
        sets += [(option_label(t), [t], None) for t in tables]
        # An extract joined to a live table fails, so extracts are scored
        # together too, apart from the warehouse tables they cannot be mixed
        # with.
        copies = [t for t in tables if t["kind"] == extracts.KIND]
        if len(copies) > 1:
            # A source that extends an extracted one reads its copy, so its own extract is left out when no more
            # queries fail without it.
            few = extracts.least(copies, obj.get("extract_model") or {})
            fails = lambda ts: score(rows, ts, obj, "all-extracts")[0]["queries_failing"]  # noqa: E731
            sets.append(("all-extracts", few if len(few) == len(copies) or fails(few) <= fails(copies) else copies,
                         None))
        if len(tables) > 1:
            sets.append(("all", tables, None))
    failed: list[tuple[str, str]] = []
    targets = obj["objective"] == "targets"
    # The fastest search's Pareto front (choose), kept on the fastest option.
    archive: dict[str, Any] = {}
    if tables:
        goals = [("fastest", obj, "fastest")]
        # Under `latency` the pick is the fastest set within the limits, and
        # the cheapest stands beside it so a person sees what the speed costs.
        # Under `targets` the cheapest that meets them is the pick. Priced or
        # not: with a price missing it is the fewest bytes, or the least time
        # (costmodel.cost_order).
        latency = obj["objective"] == "latency"
        priced = targets or latency or base["usd_per_day"] is not None
        if priced and not targets and not latency and not any(obj.get(k) for k in costmodel.COST_LIMITS):
            goals += [(f"fastest-{round(step * 100)}", {**obj, "max_cost_vs_baseline": step},
                       "fastest") for step in costmodel.BUDGET_STEPS]
        if priced:
            goals.append(("cheapest", obj, "cheapest"))
        found: list[list[dict[str, Any]]] = []
        # Every set scored: the options above, and each search's as it runs.
        # The cheapest is last, and ordered over all of them (choose).
        pool = {frozenset(id(t) for t in ts): ts for _, ts, _ in sets}
        for name, o, goal in goals:
            ts, how = choose(rows, tables, o, goal, archive if name == "fastest" else None, pool)
            meets = not targets or score(rows, ts, o, "x")[0]["feasible"]
            if (ts or goal == "cheapest") and meets:
                sets.append((name, ts, how))
                found.append(ts)
            else:
                failed.append((name, how))
        if targets and not any(n == "cheapest" for n, _, _ in sets):
            # No set meets every target: show the one that misses by least,
            # and name what misses.
            near = closest(rows, [[], *([t] for t in tables), tables, *found], obj)
            sets.append(("closest", near, "no set of tables tried meets every domain's targets; "
                                          "this one misses by least"))
    # One row per distinct set of tables: when the fastest, the cheapest and a
    # budget step pick the same tables, they are one option with several
    # names (`also`), so the person compares real choices.
    merged: list[tuple[str, list[dict[str, Any]], str | None]] = []
    also: dict[str, list[str]] = {}
    seen: dict[tuple[str, ...], str] = {}
    order = ({"baseline": 0, "candidate": 1, "cheapest": 2, "closest": 2, "fastest": 3} if targets
             else {"baseline": 0, "candidate": 1, "fastest": 2, "cheapest": 3})
    for name, ts, how in sorted(sets, key=lambda x: order.get(x[0], 4)):
        key = tuple(sorted(json.dumps(t, sort_keys=True, default=str) for t in ts))
        if key in seen:
            also.setdefault(seen[key], []).append(name)
            continue
        seen[key] = name
        merged.append((name, ts, how))
    got = [(score(rows, ts, obj, name), how) for name, ts, how in merged]
    for (o, _), _h in got:
        if also.get(o["option"]):
            o["also"] = also[o["option"]]
    opts = []
    for (o, _), how in got:
        if how:
            o["how_found"] = how
        opts.append(o)
    for o in opts:
        if o["option"] == "closest":
            o["closest"] = True
        # The fastest set may be another option's too (`also`): the archive
        # is its search's, whichever name the option shows.
        if is_option(o, "cheapest"):
            o["never_picked"] = archive.get("left_out") or {}   # tables no search may choose, and why
        if is_option(o, "fastest") and archive.get("pareto") is not None:
            o["pareto"] = archive["pareto"]
            o["sets_scored"] = archive.get("sets_scored")
    for name, how in failed:
        if targets and any(o["option"] == "closest" for o in opts):
            continue
        opts.append({**score(rows, [], obj, name)[0], "feasible": False,
                     "why_not": how, "how_found": how})
    # A search that chose nothing because no table had a forecast cannot tell either.
    unknown = sorted({m for o in opts for m in (o.get("cannot_tell") or {}).get("missing") or []})
    for o in opts:
        if unknown and not o["feasible"] and not o.get("tables"):
            o["cannot_tell"] = {"queries": 0, "missing": unknown}
    preds = [p for (_, ps), _ in got for p in ps]
    lead = "cheapest" if targets else "fastest"
    opts.sort(key=lambda o: (not o["feasible"] and o["option"] != "closest", o["option"] != lead,
                             latency_key(o) if obj["objective"] == "latency" else
                             (o["objective_after"] if o["objective_after"] is not None else math.inf),
                             unknown_last(o["build_ms_per_day"]), o["option"]))
    return opts, preds


def closest(rows: list[dict[str, Any]], sets: list[list[dict[str, Any]]],
            obj: dict[str, Any]) -> list[dict[str, Any]]:
    """Of `sets`, the one that misses the domains' targets by least
    (domains.miss_key: fewest domains missed, then the smallest overshoot,
    then the cost, costmodel.cost_order, among those that tie). Only the targets decide it: a set that breaks another
    limit (a budget, a conflict) is passed over when any set does not."""
    got = [score(rows, ts, obj, "x")[0] for ts in sets]
    misses = [(any(not w.startswith("needs ") for w in o["blocked"]), *domains.miss_key(o["domains"])) for o in got]
    tied = [i for i, miss in enumerate(misses) if miss == min(misses)]
    places = costmodel.cost_order([got[i] for i in tied])
    if not any({"usd", "bytes"} & set(costmodel.costs_known(got[i])) for i in tied):
        places = [0] * len(tied)        # no price and no bytes: fewer tables, not less database time
    return sets[min(zip(places, tied), key=lambda x: (x[0], len(sets[x[1]]), got[x[1]]["usd_per_day"] is None, x[1]))[1]]


# ------------------------------------------------------------------ check (learn)

def replay_threads(meta: dict[str, Any] | None) -> Any:
    """The server's thread count as a replay's run.json records it, or None.
    Read speeds scale with threads, so a calibration says which it was
    measured at. No run.json written by query_replay through 0.23.0 records
    it (the server logs `duckdb.threads` at startup instead)."""
    for k, v in (meta or {}).items():
        if "thread" in k.lower() and v is not None:
            return v
        if isinstance(v, dict):
            got = replay_threads(v)
            if got is not None:
                return got
    return None


def stored_read_speeds(per_query: list[dict[str, Any]], tables: list[dict[str, Any]],
                       table_read_ms: float) -> dict[str, Any]:
    """The rows a second a built stored copy was read at, from each query it
    answered in a replay: the copy's rows over the warm time less
    `table_read_ms`, the inverse of costmodel.stored_read_ms. Distinct counts
    apart (`stored_distinct_rows_per_second`), since a hosted deployment read
    them about 13 times slower. Each speed is the median of its queries, with
    the range, so a spread wider than costmodel.STORED_READ_ERROR (reads
    timed at different settings, or a cold cache) is said, not averaged
    away. A read no slower than `table_read_ms` says nothing about rows a
    second, and is counted in `too_fast` instead."""
    rows_of = {t["source"]: t["rows"] for t in tables
               if t.get("kind") == "materialized" and t.get("rows")}
    got: dict[str, list[float]] = {}
    too_fast = 0
    for c in per_query:
        n = rows_of.get(c.get("source"))
        if c.get("answered_kind") != "materialized" or not n or c.get("warm_ms") is None:
            continue
        spent = c["warm_ms"] - table_read_ms
        if spent <= 0:
            too_fast += 1
            continue
        key = ("stored_distinct_rows_per_second" if c.get("distinct_count")
               else "stored_scan_rows_per_second")
        got.setdefault(key, []).append(n / spent * 1000)
    out: dict[str, Any] = {"too_fast": too_fast}
    for key, xs in got.items():
        xs.sort()
        out[key] = {"rows_per_second": round(xs[len(xs) // 2]), "queries": len(xs),
                    "low": round(xs[0]), "high": round(xs[-1]),
                    "wide": xs[-1] > xs[0] * costmodel.STORED_READ_ERROR}
    return out


def build_names(t: dict[str, Any]) -> set[str]:
    """The names a build report may give an option's table: its own name,
    the plan's (`plan_name`), a stored copy's source, and Publisher's name
    for a stored view or named query (`<source>__<view>__view`,
    `<query>__query`), read from a forecast's "stored view s.v" name too."""
    names = {str(x) for x in (t.get("name"), t.get("plan_name")) if x}
    if t.get("kind") == "materialized" and t.get("source"):
        names.add(str(t["source"]))
    hit = re.fullmatch(r"stored view (\w+)\.(\w+)", str(t.get("name") or ""))
    if hit:
        names.add(f"{hit.group(1)}__{hit.group(2)}__view")
    hit = re.fullmatch(r"stored query (\w+)", str(t.get("name") or ""))
    if hit:
        names.add(f"{hit.group(1)}__query")
    return names


def match_builds(opt: dict[str, Any], builds: list[dict[str, Any]]
                 ) -> list[tuple[dict[str, Any], dict[str, Any] | None]]:
    """Each table the option builds, beside the build a replay's server
    reported for it: None when none did, or when two tables or two builds
    answer to one name, since which is which is then a guess."""
    names: dict[str, set[str]] = {}
    for t in opt.get("tables") or []:
        names.setdefault(table_name(t), set()).update(build_names(t))
    mine = opt.get("builds") or []
    hits = [[m for m in builds if m.get("source") in names.get(b["table"], {b["table"]})] for b in mine]
    taken = [id(h[0]) for h in hits if len(h) == 1]
    return [(b, h[0] if len(h) == 1 and taken.count(id(h[0])) == 1 else None) for b, h in zip(mine, hits)]


def builds_reused(built: list[dict[str, Any]], meta: dict[str, Any] | None) -> bool:
    """Whether a replay's tables were reused from an earlier build, so their
    build times are that build's: the server's latest materialization
    finished longer after the newest of them was written than all their
    builds took together, which a build of its own cannot do. A replay's
    run.json records when the latest materialization completed, not when it
    started."""
    done = (((meta or {}).get("materialization") or {}).get("latestMaterialization") or {}).get("completedAt")
    stamps = [b.get("builtAt") for b in built]
    if not built or not done or not all(stamps):
        return False

    def at(x: str) -> datetime.datetime:
        return datetime.datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    try:
        gap_ms = (at(done) - max(at(x) for x in stamps)).total_seconds() * 1000
    except ValueError:
        return False
    return gap_ms > sum(b.get("buildMs") or 0 for b in built)


def check(sim: dict[str, Any], replay_rows: list[dict[str, Any]],
          builds: list[dict[str, Any]] | None = None, option: str | None = None,
          replay: str | None = None, meta: dict[str, Any] | None = None,
          min_delta_ms: float = speed_rules.MIN_DELTA_MS) -> dict[str, Any]:
    """Each guess of the simulation's first non-baseline option against a
    replay of the built candidate: which table answered each query and in how
    long, and what each table took to build (`builds`, the replay's
    `materialization.builds`).

    `guesses` ranks the three estimates by how far each moved the predicted
    warehouse time a day, so the one to improve first is on top. `calibration`
    is what was measured, for the next `simulate --calibrate`: with a
    stored copy answered, its read speeds (stored_read_speeds), with the
    replay (`replay`) and the thread count its run.json (`meta`) records.
    A table read is inside its forecast band when it misses the band by no
    more than `min_delta_ms`, the keep rule's floor ([performance]
    min_delta_ms): below it a fast query's calls differ by noise alone."""
    opt = next((o for o in sim["options"] if (o["option"] == option if option
                                              else o["option"] != "baseline")), None)
    if not opt:
        raise SystemExit(f"the simulation has no option {option!r} to check" if option
                         else "the simulation has no option to check")
    measured = {r["qid"]: r for r in replay_rows}

    # Which tables the replay used or considered, by kind and source (a built table's id is
    # opaque). A replay of a different build says nothing about a table it
    # never had: those predictions are left out, not counted as wrong.
    def src(r: dict[str, Any]) -> str | None:
        return r.get("source") or (r.get("shape") or {}).get("sourceName")
    # A table the router passed over (`skipped`) was built too: its reasons
    # are what the check learns from.
    # A table is its kind, source and, for a rollup, its grain: two rollups
    # of one source are two tables. The path report names a rollup's grain
    # (query_replay keeps it); a replay from a server that does not is
    # matched on kind and source alone, and the check says which.
    def grain(x: dict[str, Any]) -> tuple[str, ...] | None:
        g = x.get("grain")
        return tuple(sorted(g)) if g else None
    # The path report names a stored view or named query `view` or `query`;
    # the plan calls both `answer`, keyed by the source it was planned on
    # (for a dry-run named query, the query's own name), so a replay row one
    # answered is read under both its own source and that one.
    answer_src = {q: t.get("source") for t in opt.get("tables") or [] if t.get("kind") == "answer"
                  for q in t.get("answers") or []}
    # Two stored views on one source are one tuple above. For those, a view is
    # in the replay only when a call of it was answered by, or passed over,
    # a stored result: the replay of another view on that source says
    # nothing of it.
    answer_of: dict[str, set[int]] = {}
    views_on: dict[Any, set[int]] = {}
    for i, t in enumerate(opt.get("tables") or []):
        for q in t.get("answers") or [] if t.get("kind") == "answer" else []:
            answer_of.setdefault(q, set()).add(i)
            views_on.setdefault(t.get("source"), set()).add(i)
    answer_seen = set().union(*[answer_of[r["qid"]] for r in replay_rows if r.get("qid") in answer_of and (
        rules.kind(r) in STORED_RESULT_KINDS
        or any(k.get("kind") in STORED_RESULT_KINDS for k in r.get("skipped") or []))])

    def seen_as(k: str | None, r: dict[str, Any], g: tuple[str, ...] | None) -> set[tuple]:
        if k not in STORED_RESULT_KINDS:
            return {(k, src(r), g)}
        return {("answer", src(r), None), ("answer", answer_src.get(r.get("qid"), src(r)), None)}
    in_replay = (set().union(*[seen_as(rules.kind(r), r, grain(r.get("served_by") or {})) for r in replay_rows
                               if rules.kind(r) not in (rules.LIVE, None)])
                 | set().union(*[seen_as(k.get("kind"), r, grain(k)) for r in replay_rows
                                 for k in r.get("skipped") or [] if k.get("kind")]))
    planned = {(t.get("kind"), t.get("source"), grain(t) if t.get("kind") == "rollup" else None)
               for t in opt.get("tables") or []}
    if not planned:
        raise SystemExit(
            f"Invalid --check: {opt['option']} plans no table, so a replay can check nothing "
            f"about it. Fix: name an option that builds a table with --option")

    def same(p_: tuple, r_: tuple) -> bool:
        return p_[:2] == r_[:2] and (p_[2] is None or r_[2] is None or p_[2] == r_[2])

    def name(t: tuple) -> str:
        return f"{t[0]} of {t[1]}" + (f" by {', '.join(t[2])}" if t[2] else "")
    found = {p_ for p_ in planned if any(same(p_, r_) for r_ in in_replay)}
    absent = sorted(name(p_) for p_ in planned - found)
    grain_unchecked = sorted(name(p_) for p_ in found if p_[2] is not None and not any(
        same(p_, r_) and r_[2] == p_[2] for r_ in in_replay))
    if not found:
        raise SystemExit(
            f"Invalid --against: the replay never used any of {opt['option']}'s tables "
            f"({costmodel.without_paths(', '.join(absent), costmodel.path_names(opt))}), so it measured a different build and can check nothing "
            f"here. Fix: build the option's tables, replay them, and check against that replay")
    out, skipped = [], []
    for p in sim["predictions"]:
        if p["option"] != opt["option"] or p["qid"] not in measured:
            continue
        m = measured[p["qid"]]
        got = (rules.kind(m), src(m), grain(m.get("served_by") or {}))
        if got[0] in STORED_RESULT_KINDS:
            got = ("answer", answer_src.get(p["qid"], src(m)), None)
        if (p.get("answered_by") not in (None, rules.LIVE)
                and not any(r_[:2] == (p["answered_by"], p.get("source")) for r_ in in_replay)) or (
                p.get("answered_by") == "answer" and len(views_on.get(answer_src.get(p["qid"]), ())) > 1
                and not answer_of[p["qid"]] & answer_seen) or (
                got[0] not in (rules.LIVE, None) and not any(same(p_, got) for p_ in planned)):
            skipped.append(p["qid"])
            continue
        kind = (m.get("served_by") or {}).get("kind")
        warm = m.get("min_ms") if m.get("min_ms") is not None else m["median_ms"]
        lo, hi = p.get("low_ms"), p.get("high_ms")
        out.append({"qid": p["qid"], "count": p.get("count") or 1, "source": p.get("source"),
                    "answered_kind": kind,
                    "distinct_count": bool(p.get("distinct_count")
                                           or "(a distinct count)" in str(p.get("method") or "")),
                    "predicted_covered": p["covered"],
                    "answered_by_table": kind not in ("live", None),
                    "method": p.get("method"),
                    "predicted_ms": p["predicted_ms"], "measured_ms": m["median_ms"],
                    "warm_ms": warm,
                    # A table read is forecast warm, so its band is checked
                    # against the warm call.
                    "in_band": None if lo is None or hi is None else lo - min_delta_ms <= warm <= hi + min_delta_ms,
                    "error_ms": round(m["median_ms"] - p["predicted_ms"], 1)})
    wrong = [c for c in out if c["predicted_covered"] != c["answered_by_table"]]
    # Why the router passed over the tables it was predicted to use: its own
    # reasons, kept so the next simulation does not predict them again.
    refused: dict[str, set[str]] = {}
    for c in wrong:
        m = measured[c["qid"]]
        c["router_said"] = sorted({f"{k.get('reason')}: {k.get('detail')}" for k in m.get("skipped") or []
                                   if k.get("reason") not in (None, "GRAIN_TOO_COARSE")
                                   and "does not store" not in (k.get("detail") or "")})[:3]
        for k in m.get("skipped") or []:
            hit = re.search(r"stored `(\w+)` \(\w+\) cannot hold", k.get("detail") or "")
            if hit and (m.get("shape") or {}).get("sourceName"):
                refused.setdefault(m["shape"]["sourceName"], set()).add(hit.group(1))
    hits = [c for c in out if c["answered_by_table"] and c["predicted_covered"]]
    read = sorted(c["measured_ms"] for c in hits)
    served = set().union(*[build_names(t) for t in opt.get("tables") or [] if t.get("kind") != "refused"])
    built = [b for b in builds or [] if b.get("source") in served and b.get("buildMs") is not None]
    # Each table's own build beside its forecast; a table whose build is not reported is on neither side.
    paired = [(b, m) for b, m in match_builds(opt, builds or []) if m and m.get("buildMs") is not None]
    measured_build = sum(m["buildMs"] for _, m in paired) if paired else None
    assumed_build = None if any(b["ms"] is None for b, _ in paired) else round(sum(b["ms"] for b, _ in paired), 1)
    guesses = [
        {"guess": "table_read_ms: how long a query a table answers takes",
         "error_ms_per_day": round(sum((c["measured_ms"] - c["predicted_ms"]) * c["count"]
                                       for c in hits), 1)},
        {"guess": "which queries a table answers (the router's grain rule)",
         "error_ms_per_day": round(sum((c["measured_ms"] - c["predicted_ms"]) * c["count"]
                                       for c in wrong), 1)}]
    if paired and assumed_build is not None:
        guesses.append({"guess": "build time: about the slowest live query on the source",
                        "error_ms_per_day": round(sum((m["buildMs"] - b["ms"]) * b["per_day"] for b, m in paired), 1)})
    guesses.sort(key=lambda g: -abs(g["error_ms_per_day"]))
    calibration = {}
    if read:
        calibration["table_read_ms"] = read[len(read) // 2]
    if paired and assumed_build:
        calibration["build_factor"] = round(
            measured_build / assumed_build * sim["objective"].get("build_factor", 1.0), 4)
    scanned = {str(b["source"]): b["scannedBytes"] for b in built
               if b.get("scannedBytes") is not None}
    if scanned:
        calibration["build_bytes"] = scanned
    if refused:
        calibration["refused_fields"] = {k: sorted(v) for k, v in refused.items()}
    speeds = stored_read_speeds([c for c in out if c["answered_by_table"]], opt.get("tables") or [],
                                sim["objective"]["table_read_ms"])
    read_speeds = {k: v for k, v in speeds.items() if k != "too_fast"}
    for k, v in read_speeds.items():
        calibration[k] = v["rows_per_second"]
    if read_speeds:
        threads = replay_threads(meta)
        calibration["read_speeds_from"] = {
            "replay": replay, "threads": threads,
            **({} if threads is not None else
               {"threads_note": "the replay's run.json does not record the server's thread count"})}
    banded = [c for c in hits if c["in_band"] is not None]
    return {"option": opt["option"], "queries": len(out), "coverage_wrong": wrong,
            "tables_not_in_replay": absent, "skipped": skipped, "grain_unchecked": grain_unchecked,
            "table_reads": len(hits),
            "table_reads_in_band": sum(1 for c in banded if c["in_band"]),
            "out_of_band": [{k: c[k] for k in ("qid", "method", "predicted_ms", "warm_ms")}
                            for c in banded if not c["in_band"]],
            "measured_table_read_ms": calibration.get("table_read_ms"),
            "assumed_table_read_ms": sim["objective"]["table_read_ms"],
            "predicted_build_ms": assumed_build if paired else opt.get("build_ms"), "measured_build_ms": measured_build,
            "build_reused": builds_reused(built, meta), "min_delta_ms": min_delta_ms,
            "read_speeds": speeds if read_speeds or speeds["too_fast"] else None,
            # A day's cost, predicted and measured, part by part.
            "cost": cost_report.measured_cost(sim, opt, out, measured, match_builds(opt, builds or [])),
            "guesses": guesses, "calibration": calibration, "per_query": out}


def check_lines(got: dict[str, Any], against: str) -> list[str]:
    """What `check` found, for the person: the table reads inside their
    forecast band (give or take the floor), the ones outside, and the
    predictions checked, with the build."""
    floor = got.get("min_delta_ms") or 0
    lines = [f"{got['table_reads_in_band']} of {got['table_reads']} table reads warm inside their forecast band"
             + (f", give or take {floor:g} ms" if floor else "")]
    for c in got["out_of_band"][:10]:
        lines.append(f"  outside: {c['qid']}: forecast {c['predicted_ms']} ms ({c['method']}), "
                     f"measured warm {c['warm_ms']} ms")
    ms, assumed = got.get("measured_build_ms"), got.get("predicted_build_ms")
    build = ("no build of its tables was reported" if ms is None else
             f"the tables were reused from an earlier build, which took {ms:g} ms" if got.get("build_reused")
             else f"the build took {ms:g} ms") + (f" (assumed {assumed:g})" if assumed is not None else "")
    read = got.get("measured_table_read_ms")
    lines.append(f"{got['queries']} predictions checked against {against}: {len(got['coverage_wrong'])} wrong "
                 f"about which table answers; "
                 + (f"a table answered in {read:g} ms" if read is not None else "no table read was timed")
                 + f" (assumed {got['assumed_table_read_ms']:g}); {build}")
    return lines + cost_report.measured_lines(got.get("cost"))


def read_speed_lines(got: dict[str, Any]) -> list[str]:
    """What a check measured of a stored copy's read speed, for the person."""
    sp = got.get("read_speeds") or {}
    cal = got.get("calibration") or {}
    src = cal.get("read_speeds_from") or {}
    out = []
    for key in ("stored_scan_rows_per_second", "stored_distinct_rows_per_second"):
        v = sp.get(key)
        if not v:
            continue
        out.append(f"{key} = {v['rows_per_second']:,} (median of {v['queries']} stored-copy reads in "
                   f"{src.get('replay') or got.get('against')}, "
                   + (f"{src['threads']} threads" if src.get("threads") is not None
                      else "thread count not recorded") + ")")
        if v["wide"]:
            out.append(f"  ! its reads disagree widely, {v['low']:,} to {v['high']:,} rows a second: "
                       f"more than {costmodel.STORED_READ_ERROR:g} times apart. A cold read or another "
                       f"setting in the replay; check it before calibrating with it")
    if sp.get("too_fast"):
        out.append(f"{sp['too_fast']} stored-copy reads took no longer than table_read_ms, so they say "
                   f"nothing of rows a second")
    return out


def check_report(got: dict[str, Any], sim: dict[str, Any], against: str, out: pathlib.Path) -> list[str]:
    """Every line --check prints of a check, each table by its short name."""
    lines = check_lines(got, against)
    if got["tables_not_in_replay"]:
        lines.append(f"  ! the replay never used {', '.join(got['tables_not_in_replay'])}: "
                     f"{len(got['skipped'])} predictions about them (or about tables the option does "
                     f"not have) are left out")
    if got["grain_unchecked"]:
        lines.append(f"  ! the replay's server did not report a rollup's grain, so "
                     f"{', '.join(got['grain_unchecked'])} matched on kind and source alone")
    lines.append("which guess was furthest off, in warehouse ms a day:")
    lines += [f"  {g['error_ms_per_day']:+g}  {g['guess']}" for g in got["guesses"]]
    lines += read_speed_lines(got)
    # Not a next step: after a keep the workflow proposes the candidate (R prints that step).
    lines.append(f"a later simulation reads this calibration: simulate --from <replay> --calibrate {out} (or copy its "
                 f"values into [performance])")
    names = costmodel.path_names(sim)
    for c in got["coverage_wrong"]:
        lines.append(f"  {c['qid']}: predicted {'a table' if c['predicted_covered'] else 'live'}, "
                     f"measured {'a table' if c['answered_by_table'] else 'live'}")
        # Shortened before it is cut, so no cut leaves part of a path.
        lines += [f"      router: {costmodel.without_paths(w, names)[:200]}" for w in c.get("router_said") or []]
    return [costmodel.without_paths(x, names) for x in lines]


def calibrate(obj: dict[str, Any], path: pathlib.Path,
              runs: pathlib.Path | None = None) -> dict[str, Any]:
    """The objective with what a check measured in place of the guesses. A
    check against a simulated replay measured nothing, so it is refused: the
    replay is the one the check names (`against`), or its file name says.

    A stored copy's read speeds replace eval.toml's (or an earlier
    calibration's) too. Speeds from replays at different settings (threads,
    memory) are not one speed, so when the new one is more than
    costmodel.STORED_READ_ERROR from the one it replaces, or the check's own
    reads disagree that widely, it is said on stderr, with each replay."""
    got = json.loads(path.read_text())
    against = got.get("against") or (path.stem[len("check-"):] if path.stem.startswith("check-") else None)
    if runs is not None and against and (runs / against / "run.json").is_file():
        meta = json.loads((runs / against / "run.json").read_text())
        if simulated_replay(read_replay(runs / against), meta):
            raise SystemExit(f"Invalid --calibrate {path}: its check was against {against}, a replay "
                             f"under simulated materialization, which measured no table read. Fix: "
                             f"check against a replay of the built option with simulation off")
    cal = got.get("calibration") or {}
    src = cal.get("read_speeds_from") or {}
    for key in ("stored_scan_rows_per_second", "stored_distinct_rows_per_second"):
        new, old = cal.get(key), obj.get(key)
        if new and old and max(new, old) > min(new, old) * costmodel.STORED_READ_ERROR:
            print(f"  ! {key}: {new:,} rows a second measured in {src.get('replay') or against} "
                  f"({'threads ' + str(src['threads']) if src.get('threads') is not None else 'threads not recorded'}) "
                  f"replaces {old:,} from "
                  f"{obj.get('read_speeds_from', {}).get('replay') or obj.get('calibratedFrom') or 'eval.toml'}, "
                  f"more than {costmodel.STORED_READ_ERROR:g} times apart: the replays were likely taken at "
                  f"different settings; calibrate from one taken at the host's", file=sys.stderr)
        if (got.get("read_speeds") or {}).get(key, {}).get("wide"):
            v = got["read_speeds"][key]
            print(f"  ! {key}: the reads in {src.get('replay') or against} disagree widely "
                  f"({v['low']:,} to {v['high']:,} rows a second); the median is used", file=sys.stderr)
    # Where each read speed it sets was measured (costmodel.read_speed_source says it).
    sources = {**(obj.get("read_speed_sources") or {}),
               **{k: f"measured in replay {src.get('replay') or against} (the calibration {path.name})"
                  for k in ("stored_scan_rows_per_second", "stored_distinct_rows_per_second") if cal.get(k)}}
    return {**obj, **{k: v for k, v in cal.items() if v is not None},
            "calibratedFrom": str(path), **({"read_speed_sources": sources} if sources else {})}


# ------------------------------------------------------------------ output

TEMPLATE = HERE.parent / "templates" / "speed-options-package"


def csv_value(v: Any, names: Iterable[str] = ()) -> Any:
    # yes/no, not True/False, which DuckDB would read as a boolean column.
    if isinstance(v, bool):
        return "yes" if v else "no"
    # A list or a dict is written as its text, which may name a table by its path.
    return v if v is None or isinstance(v, (int, float)) else costmodel.without_paths(str(v), names)


def pick(sim: dict[str, Any]) -> dict[str, Any] | None:
    """The option the objective picks: under `targets` the cheapest that
    meets every domain's targets, else the closest; otherwise the fastest."""
    names = ("cheapest", "closest") if sim["objective"].get("objective") == "targets" else ("fastest",)
    return next((x for n in names for x in sim["options"] if is_option(x, n)), None)


def domain_rows(sim: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per option and domain: domains.csv, which `R options` stores
    as `domain_result`."""
    chosen = pick(sim)
    serving = (sim["objective"].get("targets") or {}).get("serving")
    return [{**d, "option": x["option"], "serving": serving, "option_usd_per_day": x.get("usd_per_day"),
             "price_basis": x.get("price_basis"), "closest": bool(x.get("closest")),
             "chosen": x is chosen}
            for x in sim["options"] for d in x.get("domains") or []]


def domain_lines(sim: dict[str, Any]) -> list[str]:
    """The pick's result per domain, for the report."""
    x = pick(sim)
    if not x or not x.get("domains"):
        return []
    out = [f"{'closest (no option meets every target)' if x.get('closest') else x['option']}, per domain:"]
    for d in x["domains"]:
        out.append(f"  {'ok ' if d['meets'] else 'NO '} {d['domain']}: p95 {span(d['p95_ms'])} ({d['p95_basis']}) "
                   f"of {span(d['tail_ms'])}"
                   + (f"; report {d['slowest_report']} loads in about {span(d['report_load_ms'])} "
                      f"({d['report_tiles']} tiles, an estimate)" if d.get("slowest_report") else "")
                   + (f"; refreshed every {d['staleness_hours']:g} h of {d['freshness_hours']:g}"
                      if d.get("staleness_hours") else "; live")
                   + (f"  ({d['why_not']})" if d.get("why_not") else ""))
    return out


DOMAIN_COLUMNS = ["option", "domain", "serving", "freshness_hours", "tail_ms", "staleness_hours",
                  "refreshes_per_day", "p95_ms", "p95_basis", "queries", "runs_per_day", "slowest_tile",
                  "slowest_tile_ms", "slowest_report", "report_load_ms", "report_tiles", "report_load_basis",
                  "option_usd_per_day", "price_basis", "meets", "why_not", "closest", "chosen"]


# What an option with no forecast leaves empty in options.csv: its numbers are
# today's times, which would read as "no change".
FORECAST_COLUMNS = ("objective_after", "objective_low", "objective_high", "p50_after_ms", "p95_after_ms",
                    "slow_share_after", "saved_ms_per_day", "faster_queries")


def no_forecast(o: dict[str, Any]) -> bool:
    """Whether an option's times are today's: no table has a forecast for any query it answers."""
    return bool(o.get("cannot_tell")) and o["cannot_tell"]["queries"] in (0, o["covered"])


def write_csvs(dir_: pathlib.Path, sim: dict[str, Any]) -> None:
    stored = {**sim, "options": [{**o, **dict.fromkeys(FORECAST_COLUMNS)}
                                 if no_forecast(o) else o
                                 for o in sim["options"]],
              "predictions": [{**p, "predicted_ms": None} if p.get("cannot_tell") else p
                              for p in sim["predictions"]]}
    names = costmodel.path_names(sim)
    for name, cols, rows in (("options.csv", OPTION_COLUMNS, stored["options"]),
                             ("predictions.csv", PREDICTION_COLUMNS, stored["predictions"]),
                             ("domains.csv", DOMAIN_COLUMNS, domain_rows(sim))):
        with (dir_ / name).open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            w.writeheader()
            w.writerows({k: csv_value(v, names) for k, v in r.items()} for r in rows)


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
    for t in pkg.rglob("*.tmpl"):
        t.rename(t.with_name(t.name[:-len(".tmpl")]))
    write_csvs(pkg, sim)
    with (pkg / "assumptions.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["kind", "text"])
        w.writerow(["objective", report(sim).splitlines()[0].capitalize() + "."])
        names = costmodel.path_names(sim)
        for a in sim["assumptions"]:
            w.writerow(["assumption", costmodel.without_paths(a, names)])
    return pkg


def candidate_dry_run_lines(outcome: str, failure: dict[str, Any] | None = None,
                            unreported: list[str] | None = None) -> list[str]:
    """The report's lines for a candidate's dry run, each naming the R step
    it leads to (workflows/improve-latency.md, steps 5 and 6)."""
    if outcome == "load_fails":
        found = (failure or {}).get("load_lines") or []
        codes = (failure or {}).get("load_codes") or []
        head = ("dry run: the package does not load. That is not \"no table serves\": the package as "
                "written would not publish")
        if codes and set(codes) <= set(DESTINATION_CODES):
            head += (". Every finding says this server has no managed DuckLake connection and storage "
                     "destination to build the extract into, so the declaration's other checks (its "
                     "origin's types and collations) did not run. Configure one and dry-run again; with "
                     "none, record R predict --dry-run load_fails and say so in the write-up")
        elif found:
            head += ". Fix each line's finding in the edit and dry-run again; never predict it"
        else:
            head += (": " + str((failure or {}).get("verdict_message") or "")
                     + ". Fix what it names and dry-run again; never predict it")
        return [head] + [f"  {l}" for l in found]
    if outcome == "not_checkable" and unreported:
        return ["dry run: not checkable here. The package loaded, but the dry run returned no build plan "
                "(Publisher sends one only for a package that also declares a persist source), so it did "
                "not say whether " + ", ".join(f"the extract of {s}" for s in unreported) + " is planned "
                "or refused. A load that fails names any declaration finding, so the declaration binds. "
                "Record it with R predict --dry-run not_checkable; on a local server that watches the "
                "package, GET …/packages/<package>/build-plan lists the extract, and /status its state"]
    return [{"serves": "dry run: its tables would serve, or its extracts are planned (R predict --dry-run serves)",
             "no_table_serves": "dry run: no table would serve (R reject --reason no_table_serves)",
             "not_checkable": "dry run: not checkable here. Every extract it plans was refused as "
                              "extract-origin-unreachable: this server could not describe its origin (over "
                              "a publisher proxy, the remote did not answer the describe), which says "
                              "nothing about the host. Record it with R predict --dry-run not_checkable and "
                              "measure it on a host; never reject it as no_table_serves"}[outcome]]


# A table the model already declares. The simulation builds nothing, so it
# cannot time one: a confirm replay over the built table does, on this
# machine for a direct connection, on the host through a proxy.
DECLARED = "; already in the model, so it is not proposed again; a confirm replay over its built table measures its effect"


def report(sim: dict[str, Any]) -> str:
    return costmodel.without_paths(full_report(sim), costmodel.path_names(sim))


def full_report(sim: dict[str, Any]) -> str:
    o = sim["objective"]
    budget = []
    if o.get("max_cost_vs_baseline"):
        budget.append(f"at most {o['max_cost_vs_baseline']:.0%} of today's cost")
    if o.get("max_usd_per_day"):
        budget.append(f"at most ${o['max_usd_per_day']:g} a day")
    if o.get("max_bytes_per_day"):
        budget.append(f"at most {costmodel.bytes_text(*[o['max_bytes_per_day']] * 2)} read a day")
    limits = ((f", data at most {o['max_staleness_hours']:g} h old" if o["max_staleness_hours"] else "")
              + (f", builds at most {o['max_build_ms_per_day']:g} ms a day" if o["max_build_ms_per_day"] else "")
              + "".join(f", {b}" for b in budget)
              + (f", every query under {o['max_query_ms']:g} ms" if o.get("max_query_ms") else ""))
    latency = o["objective"] == "latency"
    if latency:
        stale = o["max_staleness_hours"]
        aim = {"slow_share": f"the share of runs over {span(o.get('slow_query_ms') or SLOW_QUERY_MS)}",
               "p95": "the p95", "p50": "the p50"}
        lines = [f"goal: lower the latency of each query, with every answer unchanged: "
                 f"{', then '.join(aim[k] for k in LATENCY_AIMS)}. Limits, not costs "
                 f"to net against the time saved: tables refresh "
                 + ("daily" if stale == 24 else "hourly" if stale == 1 else f"every {stale:g} h" if stale
                    else "hourly")
                 + (f", and a day's builds take at most {span(o['max_build_ms_per_day'])} of warehouse time"
                    if o["max_build_ms_per_day"] else ", with no build budget")
                 + "".join(f", {b}" for b in budget)
                 + (f", every query under {o['max_query_ms']:g} ms" if o.get("max_query_ms") else "")]
    elif o["objective"] == "targets":
        t = o.get("targets") or {}
        lines = [f"goal: the cheapest option that meets every domain's targets, serving from "
                 f"{t.get('serving', 'lake')}: data at most {t.get('freshness_hours', 24):g} h old and "
                 f"the slowest 5% of runs, every report tile and every report's load under "
                 f"{span(t.get('tail_ms'))}, unless a domain says otherwise"
                 + "".join(f"; {d}: {v.get('freshness_hours', t.get('freshness_hours')):g} h, "
                           f"{span(v.get('tail_ms', t.get('tail_ms')))}"
                           for d, v in sorted((t.get("domain") or {}).items()))]
        lines += domain_lines(sim)
    else:
        lines = [f"objective: lower {o['objective']}" + limits]
    lines += price_basis_lines(o)
    dec = sim.get("declared") or {}
    for src, where in sorted((dec.get("materialized") or {}).items()):
        lines.append(f"declared: a stored copy of {src}" + (f" (storage={where})" if where else "") + DECLARED)
    for src in sorted(dec.get("extracts") or []):
        lines.append(f"declared: an extract of {src}{DECLARED}")
    for src, grain in sorted((s_, tuple(g_)) for s_, g_ in dec.get("rollups") or []):
        lines.append(f"declared: a rollup of {src} at [{', '.join(grain)}]{DECLARED}")
    if sim.get("dry_run"):
        lines += candidate_dry_run_lines(sim["dry_run"], sim.get("load_failure"), sim.get("dry_run_unreported"))
    for src in sim.get("unsized_sources") or []:
        lines.append(f"build of a stored copy of {src}: its bytes and time are a guess (the largest query "
                     f"on {src}), because [performance] source_bytes does not size {src}. Fix: read the "
                     f"table's size through the stats API (the search_database_schema tool with "
                     f"tableName), or dry-run the build SQL, and set source_bytes = {{ {src} = <bytes> }}")
    for t in sim.get("predicted_refusals") or []:
        lines.append(f"predicted refusal ({t['code']}): {t['why']}")
    for t in sim.get("row_grain_rollups") or []:
        lines.append(f"rollup not proposed: {t['why']}")
    for t in sim.get("narrow_copies") or []:
        lines.append(f"stored copy not proposed: {t['why']}")
    for t in sim.get("uncounted_rollups") or []:
        lines.append(f"rollup rows unknown: {t['source']} by {', '.join(t['grain'])} could not be counted"
                     + (f" (at most its source's {t['rows_at_most']:,} rows)"
                        if t.get("rows_at_most") is not None else "")
                     + "; kept, with no gain forecast until its rows are known")
    lines += collation_lines(sim.get("collation"))
    for w in sim.get("extract_skips") or []:
        lines.append(f"extract not proposed: {w}")
    for w in sim.get("gate_skips") or []:
        lines.append(f"not proposed (access gate): {w}")
    for src, grains in sorted((sim.get("lattice_cut") or {}).items()):
        lines.append(f"rollup candidates on {src}: the cap of {LATTICE_CAP} a source cut {len(grains)} "
                     f"(covering the least live time): " + "; ".join(", ".join(g) for g in grains[:6])
                     + ("; ..." if len(grains) > 6 else ""))
    if sim.get("lattice"):
        lines.append("rollup candidates (grain: from a query's own grain, or a pair or triple of mergeable "
                     "queries' grains; rows; the live queries it covers):")
        for x in sim["lattice"]:
            lines.append(f"  {x['source']} by {', '.join(x['grain'])} ({x['origin']}"
                         + (f", {x['rows']:,} rows" if x.get("rows") is not None else "") + "): "
                         + (", ".join(x["covers"] or []) or "none"))
    for w in sim.get("result_skips") or []:
        lines.append(f"stored result not proposed: {w}")
    for w in sim.get("oldFormWarnings") or []:
        lines.append(f"dry run warns: {w}")
    for w in sim.get("legacyAnnotations") or []:
        lines.append(f"old form, already in the model: {w}")
    lines += dry_run_lines(sim.get("dry_run_bytes"))
    for src, b in (sim.get("gate_blocked") or {}).items():
        lines.append(f"{rules.STRING_GATE_SAYS}: {src} ({b['reason']} on {', '.join(map(str, b['qids'][:5]))}"
                     + (f"; the router said: {b['detail']}" if b.get("detail") else "") + "). "
                     + (f"Not proposed: {', '.join(b['tables'])}. " if b.get("tables") else "")
                     + rules.STRING_GATE_FIX[0].upper() + rules.STRING_GATE_FIX[1:] + ".")
    lines.append("")
    for x in sim["options"]:
        band = (f" [{x['objective_low']:g} to {x['objective_high']:g}]"
                if x.get("objective_low") is not None and x["objective_low"] != x["objective_high"] else "")
        cost = f"; cost {cost_report.amount(x)}"
        if x.get("cost_unit") == "bytes" and x.get("bytes_unreported"):
            cost += f" ({x['bytes_unreported']} queries or builds did not report their bytes)"
        if x.get("lake"):
            cost += (", the lake's unknown: lake_usd_per_compute_hour is unset" if x["lake_usd_per_day"] is None
                     else f" (lake ${x['lake_usd_per_day']:.4g})" if x["usd_per_day"] is not None else "")
        name = x["option"] + (f" (= {', '.join(x['also'])})" if x.get("also") else "")
        blind = x.get("cannot_tell")
        why = f"  ({x['why_not']})" if x["why_not"] else ""
        if no_forecast(x):
            now = (f"p50 {span(x['p50_before_ms'])}, p95 {span(x['p95_before_ms'])}" if latency
                   else f"{o['objective']} {x['objective_before']}")
            lines.append(f"  ?   {name:<40} cannot tell: {'; '.join(blind['missing'])}. Today {now}; "
                         f"{x['covered']} queries would be answered by a table{why}")
            continue
        if blind:
            why = (f"; cannot tell for {blind['queries']} of them, counted above at today's time: "
                   f"{'; '.join(blind['missing'])}{why}")
        if latency:
            size = f", stores {x['stored_bytes'] / 1e9:.3g} GB" if x.get("stored_bytes") else ""
            build = ("" if not x.get("tables") else
                     f"; build {span(x['build_ms'])} a refresh, {x['refreshes_per_day']:g} a day = "
                     f"{span(x['build_ms_per_day'])} a day"
                     + (f" of {span(x['max_build_ms_per_day'])}" if x.get("max_build_ms_per_day") else "")
                     + (f" (no timed query on {', '.join(x['build_untimed'])})" if x.get("build_untimed") else "")
                     + size)
            lines.append(f"  {'ok ' if x['feasible'] else 'NO '} {name:<40} "
                         f"p50 {span(x['p50_before_ms'])} -> {span(x['p50_after_ms'])}, "
                         f"p95 {span(x['p95_before_ms'])} -> {span(x['p95_after_ms'])}, "
                         f"over {span(x['slow_query_ms'])}: {x['slow_share_before']:.0%} -> "
                         f"{x['slow_share_after']:.0%} of runs; "
                         f"{'none known to be' if x['faster_queries'] is None else x['faster_queries']} faster, "
                         f"{x['covered']} answered by a table{build}{cost}{why}")
            continue
        lines.append(f"  {'ok ' if x['feasible'] else 'NO '} {name:<40} "
                     f"{o['objective']} {x['objective_before']} -> {x['objective_after']}{band}, "
                     f"{x['covered']} queries answered by a table{cost}{why}")
    best = next((x for x in sim["options"] if is_option(x, "fastest") and x["feasible"]), None)
    lines += cost_report.limit_lines(sim) + cost_report.lines(sim)
    if sim.get("beyond_fastest"):
        lines += ["", sim["beyond_fastest"]]
    if latency:
        if best and best.get("tables"):
            lines += ["", "fastest stores or builds: " + "; ".join(
                f"{table_name(t)}" + (f" ({t['rows']:,.0f} rows)" if t.get("rows") is not None else "")
                for t in best["tables"])]
        elif any(x.get("tables") for x in sim["options"]):
            helps = speed_rules.option_help(sim["options"])
            over = next((x["why_not"] for x in sim["options"] if is_option(x, "baseline") and x.get("why_not")), None)
            lines += ["", ("the simulation picked no fastest set of tables, but it scored some that may help ("
                           + speed_rules.option_help_words({**helps, "unknown": []})
                           + "). It picks a table only when the table earns its place (min_table_saved_ms_per_day, "
                             "min_table_gain), has a forecast, and changes no model (allow_model_changes)."
                           if helps["faster"] else
                           f"the simulation picked no fastest set of tables, and the model as it is breaks a limit: "
                           f"{over}. Each option above says why." if over else
                           "fastest is the model as it is: no table here is forecast to make a query faster by "
                           "more than the noise band within the limits. Each option above says why.")
                      + (" An option marked ? is not ruled out: its time is unknown."
                         if any(x.get("cannot_tell") for x in sim["options"]) else "")]
        lines += per_query(sim, best["option"] if best else "fastest")
    lines += surface_lines(best)
    lines += pareto_lines(sim.get("pareto"), latency)
    if best:
        lines += annotation_lines(best)
        methods: dict[str, int] = {}
        for pr in sim["predictions"]:
            if pr["option"] == best["option"] and pr["covered"]:
                methods[pr["method"]] = methods.get(pr["method"], 0) + 1
        if methods:
            lines += ["", "how the fastest option's table reads were forecast:"]
            lines += [f"  {n:3} queries: {m}" for m, n in sorted(methods.items(), key=lambda kv: -kv[1])]
    stuck = sim.get("unmergeable") or []
    if stuck:
        share = sum(r["weighted_ms"] for r in stuck) / max(sim.get("weighted_ms") or 1, 1)
        lines += ["", f"no rollup can answer {len(stuck)} quer{'y' if len(stuck) == 1 else 'ies'} "
                      f"({share:.0%} of the weighted time): "
                      f"a measure they use cannot be added up across rollup rows. A stored copy of "
                      f"the source can; each line says what one is forecast to take. Last, a change to "
                      f"the model's shape, approved with its diff:"]
        # What a stored copy of the query's own source would do for it: the
        # option that stores that source alone.
        copies = {(p["qid"]): p for p in sim["predictions"]
                  if p["option"].startswith("materialized-") and p["option"].endswith("-all")
                  and p["option"] == f"materialized-{p.get('source')}-all"}
        for r in stuck[:12]:
            c = copies.get(r["qid"])
            said = ("" if not c else
                    f". A stored copy of {c['source']}: cannot tell: {c['cannot_tell']}" if c.get("cannot_tell") else
                    f". A stored copy of {c['source']}: {span(c['before_ms'])} -> {span(c['predicted_ms'])} "
                    f"({c['method']})" if c["covered"] else
                    f". A stored copy of {c['source']} alone does not answer it: {c['why_not']}")
            lines.append(f"  {r['qid']}: {r['why']}{said}")
    lines += lookups.lines(sim.get("lookups") or [])
    lines += access_gates.lines(sim.get("blocked_sources") or [])
    lines += shared_keys.lines(sim.get("shared_keys") or [], ROW_GRAIN_SHARE)
    for x in sim["options"]:
        if x.get("how_found") and x["option"] in ("fastest", "cheapest"):
            lines.append(f"\n{x['option']}: {x['how_found']}")
    lines += ["", "assumptions:"] + [f"  - {a}" for a in sim["assumptions"]]
    lines[1:1] = filter(None, (serving_line(o), freshness_line(o)))
    if calibration(o):
        # Second, after the goal: a forecast on the built-in speeds is read
        # with that in mind, not found at the end.
        lines.insert(1, calibration(o))
    return "\n".join(lines)


def annotation_lines(option: dict[str, Any]) -> list[str]:
    """What to write for each table of `option` that says it (an extract's
    `#(extract)` line, a stored result's `#(materialize)`), so the edit step
    copies it rather than rebuilding it from the option's name. A stored
    result is a model change: its lines say where the annotation goes and
    which caller is rewritten, the diff a person approves."""
    tables = option.get("tables") or []
    out: list[str] = []
    said = [t for t in tables if t.get("annotation") and t.get("kind") == extracts.KIND]
    if said:
        out += ["", f"{option['option']}: write, for each extract (into= names your managed DuckLake "
                    f"connection):"]
        for t in said:
            out += [f"  {table_name(t)}:"] + [f"    {line}" for line in str(t["annotation"]).splitlines()]
    # A dry run's stored result is already written in the candidate.
    results = [t for t in tables if t.get("stored_result") and t.get("tier") != "dry-run"]
    for shaped, head in ((False, "write, for each stored view or named query (an annotation, part of this edit):"),
                         (True, "model changes (changes_shape: true), for a person, not this edit:")):
        these = [t for t in results if bool(t.get("model_change")) is shaped]
        if these:
            out += ["", f"{option['option']}: {head}"]
            for t in these:
                out += [f"  {table_name(t)} (answers {', '.join(t.get('answers') or [])}): {t.get('change')}"]
                out += [f"    + {line}" for line in str(t["annotation"]).splitlines()]
    return out


def surface_lines(option: dict[str, Any] | None) -> list[str]:
    """Each surface's p95, slow share and open time, today and under
    `option`, for the report."""
    rows_ = (option or {}).get("surfaces")
    if not rows_:
        return []
    out = ["", f"by surface, today -> {option['option']} (open time if a surface's queries load together; "
               f"{rows_[0]['open_basis']}):"]
    for x in sorted(rows_, key=lambda x: -x["open_before_ms"]):
        out.append(f"  {x['surface'][:18]:18s} {x['queries']:3d} queries {domains.runs_text(x['runs'], 5)} runs/day  "
                   f"p95 {span(x['p95_before_ms']):>8} -> {span(x['p95_after_ms']):>8}  "
                   f"over {span(option.get('slow_query_ms'))}: {x['slow_share_before']:.0%} -> "
                   f"{x['slow_share_after']:.0%}  open {span(x['open_before_ms']):>8} -> "
                   f"{span(x['open_after_ms']):>8}")
    return out


def pareto_lines(points: list[dict[str, Any]] | None, latency: bool) -> list[str]:
    """The Pareto front as a short table: fewest tables first."""
    if not points:
        return []
    out = ["", "Pareto front of the fastest search (no set beats one on the objective, the table count and "
               "the build time a day all at once):",
           "  tables  " + ("over slow   p95       p50     " if latency else "objective   ")
           + "build/day   saved/day  set"]
    for x in sorted(points, key=lambda x: (x["table_count"], unknown_last(x["build_ms_per_day"]))):
        names = ", ".join(x["tables"]) or "(none: the model as it is)"
        out.append(f"  {x['table_count']:6d}  "
                   + (f"{x['slow_share_after']:8.1%}  {span(x['p95_after_ms']):>8} {span(x['p50_after_ms']):>8}  "
                      if latency else f"{x['objective_after']!s:>10}  ")
                   + f"{span(x['build_ms_per_day']):>9}  {span(x['saved_ms_per_day']):>9}  "
                   + (names if len(names) < 160 else names[:157] + "..."))
    return out


def dry_run_lines(d: dict[str, Any] | None) -> list[str]:
    """What the BigQuery dry runs said, for the report."""
    if not d:
        return []
    if d.get("skipped"):
        return [f"dry run: skipped: {d['skipped']}. Bytes a query did not report stay unknown"]
    out = [f"dry run (BigQuery, project {d['project']}): {costmodel.counted(d['queries'], d['builds'])} "
           f"sized; a query that reported its bytes when it ran keeps that number"]
    c = d.get("cross_check")
    if c:
        out.append(f"dry run against reported bytes, over {c['queries']} queries: the dry run reads "
                   f"{c['median_ratio']:g} times what they reported (median; {c['min_ratio']:g} to "
                   f"{c['max_ratio']:g})")
    out += [f"dry run failed: {f}" for f in d.get("failed") or []][:10]
    return out


def is_option(o: dict[str, Any], name: str) -> bool:
    """Whether option `o` is `name`: its own name, or one of the names it
    also goes by when two searches picked the same tables (`also`)."""
    return o.get("option") == name or name in (o.get("also") or [])


def beyond_fastest(opts: list[dict[str, Any]], preds: list[dict[str, Any]], shared: list[dict[str, Any]],
                   slow: float, band: float, blocked: list[dict[str, Any]] = ()) -> str | None:
    """The key more slow runs share, or the source an access gate blocks that more of them read, than `fastest` speeds
    up beyond the noise band, in words (shared_keys, access_gates). None when there is none. With no feasible
    `fastest` it says only that none was picked: another option may still help, and why none was picked is that
    option's `why_not`. A shared key is then said only when no `fastest` is listed at all."""
    best = next((o for o in opts if is_option(o, "fastest") and o["feasible"]), None)
    unfit = not best and any(is_option(o, "fastest") for o in opts)
    if unfit:
        shared = []
    runs = [(p["count"], p["predicted_ms"] < p["before_ms"] * (1 - band)) for p in preds
            if best and p["option"] == best["option"] and p["before_ms"] > slow]
    sped_up = sum(n for n, faster in runs if faster) / (sum(n for n, _ in runs) or 1)
    said = ". ".join(filter(None, (access_gates.beyond_fastest(blocked, sped_up),
                                   shared_keys.beyond_fastest(shared, sped_up, ROW_GRAIN_SHARE)))) or None
    blind = sum(1 for p in preds if best and p["option"] == best["option"] and p["before_ms"] > slow
                and p.get("cannot_tell"))
    if said and blind:
        said += (f". How fast fastest answers {blind} more slow quer{'y' if blind == 1 else 'ies'} is not known, so it "
                 f"may speed up more")
    if best or not said:
        return said
    if unfit or any(o.get("tables") for o in opts):
        return said.replace("fastest speeds up 0% of the slow runs", "the simulation picked no fastest set of tables"
                            ).replace("% of them ", "% of the slow runs ")
    return said.replace("fastest speeds up 0%", "no table proposed speeds up any")


def per_query(sim: dict[str, Any], option: str) -> list[str]:
    """One option's forecast for each query, slowest today first: what the
    pull request or the reply quotes."""
    preds = sorted((p for p in sim["predictions"] if p["option"] == option),
                   key=lambda p: -p["before_ms"])
    if not preds:
        return []
    out = ["", f"{option}, query by query (today -> forecast, low to high; what would answer it):"]
    for p in preds:
        moved = p["predicted_ms"] != p["before_ms"]
        after = "cannot tell" if p.get("cannot_tell") else span(p["predicted_ms"])
        out.append(f"  {p['qid'][:40]:40s} {span(p['before_ms']):>9} -> {after:>9}"
                   + (f" ({span(p['low_ms'])} to {span(p['high_ms'])})" if moved else "")
                   + (f"  {p['answered_by']}: {p['method']}" if p["covered"] else
                      f"  live: {p['why_not'] or 'no table in this option answers it'}"))
    return out


# The forecast's measured numbers: how long a table read takes, and how fast
# a stored copy is read. Their built-in values were measured on one data set
# (costmodel.py says which), so a forecast on them is not calibrated.
SPEED_KEYS = ("table_read_ms", "stored_scan_rows_per_second", "stored_distinct_rows_per_second")
NOT_CALIBRATED = ("NOT CALIBRATED: how fast this target reads a stored table was never measured. A small table is "
                  "forecast at the built-in table_read_ms, measured on one data set; a large one is not forecast; "
                  "and build times are a guess. Run --check against a replay of a built option, then "
                  "--calibrate with what it wrote, or set those speeds in [performance] from a measurement "
                  "of this target")


SERVING_MEANS = {
    "warehouse": "#(materialize) and #(rollup) tables in the owner's own warehouse, and no extract",
    "lake": "#(extract) copies in the managed lake, and no table in the owner's warehouse",
    "either": "#(materialize) and #(rollup) tables in the owner's own warehouse, and #(extract) copies in the "
              "managed lake"}


def serving_line(obj: dict[str, Any]) -> str | None:
    """Which `serving` the options were built under, what it allows, and
    whether the set says it or it is the default."""
    if obj.get("table_storage") not in SERVING_MEANS:
        return None
    mode = obj["table_storage"]
    return (f"serving = \"{mode}\"" + ("" if obj.get("table_storage_set") else " (ASSUMED: eval.toml does not say)")
            + f": {SERVING_MEANS[mode]}"
            + ("" if obj.get("table_storage_set") else ". Ask the owner where tables may live, and set "
               "[performance] serving to warehouse, lake or either"))


def freshness_line(obj: dict[str, Any]) -> str | None:
    """How old stored data may be under these options, and whether the set says it or it is the default."""
    if "freshness_set" not in obj:
        return None
    return (f"freshness_hours = {obj['max_staleness_hours']:g}"
            + ("" if obj["freshness_set"] else " (ASSUMED: eval.toml does not say)")
            + ": how old a stored answer may be"
            + ("" if obj["freshness_set"] else ". Ask the owner, and set [performance] freshness_hours"))


def calibration(obj: dict[str, Any]) -> str | None:
    """NOT_CALIBRATED until a calibration has replaced the built-in speeds
    (--calibrate) or eval.toml sets them; None after."""
    return None if obj.get("calibratedFrom") or obj.get("speeds_set") else NOT_CALIBRATED


def assumptions(obj: dict[str, Any], tier: str) -> list[str]:
    stale = obj["max_staleness_hours"]
    rates = obj.get("cache_hit_rate") or {}
    out = [
        *([calibration(obj)] if calibration(obj) else []),
        ("a table read is forecast, best first: measured in a replay of the built table "
         "(--measured); a table of at most "
         f"{obj.get('small_table_rows') or costmodel.SMALL_TABLE_ROWS:,.0f} rows in "
         f"table_read_ms = {obj['table_read_ms']:g} ms; a larger stored copy of a source from its rows "
         "(--count-rows), within 4 times either way, only at a speed measured on this target ("
         + "; ".join(f"{what}: {obj[k]:,.0f} rows a second, {costmodel.read_speed_source(obj, k)}" if obj.get(k)
                     else f"{what}: not known, set {k} once a copy is measured"
                     for what, k in (("a scan", "stored_scan_rows_per_second"),
                                     ("a distinct count", "stored_distinct_rows_per_second")))
         + "). Any other large table has no forecast: build it and measure"),
        ("Publisher cannot simulate a read of a stored source: its dry run says whether the table "
         "would build and serve and how large it would be, not how long a query on it takes or how "
         "long its build runs. Both are measured over the built table: locally on a direct "
         "connection (malloy-pub materialize, then R measure --confirm), or on the host after a "
         "person publishes"),
        ("a stored copy is as of its build: a confirm replay compares it with the baseline on the "
         "same data, and a difference on a source whose data moved since is not a changed answer"),
        ("a build takes about as long as the slowest live query on the same source"
         + (f", scaled by build_factor = {obj.get('build_factor', 1):g} from {obj['calibratedFrom']}"
            if obj.get("calibratedFrom") else
            ": a guess, chosen by judgement and not measured, until --calibrate measures build_factor")),
        ("a stored copy's build reads its source's whole size (source_bytes"
         + (f": {', '.join(sorted(obj['source_bytes']))}" if obj.get("source_bytes") else
            " is unset, so it reads only as much as the largest query, which is too low")
         + "); a rollup's build reads about as much as the largest query on its source"),
        ("a build is an ordinary query: its rows come back the way any query's result does, "
         "with no separate transfer charge; a build that fails still scans, and is not priced"),
        "each query's count is how often it runs in a day",
        ("result cache: " + ", ".join(f"{v:.0%} of {k} runs" for k, v in sorted(rates.items()))
         + f" answered free in {obj.get('cache_ms') or 250:g} ms" if rates
         else "no run is answered by the warehouse's result cache (set cache_hit_rate)"),
        ("tables refresh every " + (f"{stale if stale >= 24 else 24 / math.ceil(24 / stale):g} h "
                                    "to meet max_staleness_hours" if stale
                                    else "hour (no max_staleness_hours set)")),
        ("storage is priced from each table's size: a stored copy's source size, a counted "
         "table's rows times 8 bytes a column"
         if (obj.get("lake_usd_per_gb_month") or obj.get("usd_per_gb_month"))
         else "storage is not priced: set lake_usd_per_gb_month (or usd_per_gb_month)"),
        *([("an extract follows docs/extracts.md. It lives in the lake and holds the columns the "
            "workload's queries read, read off the model's text (an estimate). A query it cannot "
            "answer fails and never runs live. A rollup or a stored copy that would read an extracted "
            "source is refused. Builds a day come from freshness.window, set to max_staleness_hours; "
            "freshness.max is not a schedule, so it is not used")]
          if proposes(obj)[1] else []),
        *([f"calibrated from {obj['calibratedFrom']}: table_read_ms and build_factor = "
           f"{obj.get('build_factor', 1):g} are what that check measured"
           + (f", and a stored copy's read speeds, measured in {obj['read_speeds_from'].get('replay')} at "
              + (f"{obj['read_speeds_from']['threads']} threads" if obj["read_speeds_from"].get("threads")
                 is not None else "a thread count its run.json does not record")
              if obj.get("read_speeds_from") else "")]
          if obj.get("calibratedFrom") else []),
        (f"serving is {obj.get('table_storage') or 'warehouse'}: each table is priced where it lives. "
         "A rollup and a stored copy live in the warehouse; no storage= is proposed, since it is "
         "retired. "
         + ("No extract is proposed" if not proposes(obj)[1] else
            "An extract lives in the lake: live queries and every build's query run on the warehouse, "
            "and the lake answers from the copy and writes it for the whole build, at "
            + (f"lake_usd_per_compute_hour = {obj['lake_usd_per_compute_hour']:g}"
               if obj.get("lake_usd_per_compute_hour") is not None
               else "no price (lake_usd_per_compute_hour is unset, so the lake's cost is "
                    "unknown)"))
         + ("" if proposes(obj)[0] else ". No warehouse table is proposed: serving is lake")),
        *(["The lake's free allowance comes off first (lake_free_*): it is the organization's, "
           "so this is right only when this package is all it runs"]
          if obj.get("lake_free_compute_hours_per_month") or obj.get("lake_free_storage_gb")
          else []),
    ]
    if costmodel.billing(obj) == "uptime":
        out.append("the warehouse bills while running: queries are spread evenly over "
                   f"active_hours_per_day = {obj.get('active_hours_per_day') or 10:g}; real "
                   "traffic bunches up, so check against its own bill")
    if obj.get("stored_results") is not False:
        out.append("a stored result (#(materialize) on a view or named query) answers only a call of it "
                   "as written, exactly, distinct counts included; it is read like any table of its rows "
                   "(the replay's row count of the answer) and built in the query's own live time")
    floor = obj.get("min_table_saved_ms_per_day")
    out.append("a table in the fastest set earns its place: without it a run is back over "
               f"{span(obj.get('slow_query_ms') or SLOW_QUERY_MS)}, the objective is worse by more than "
               f"{gain_band(obj):.0%}, or the workload loses at least "
               f"{span(MIN_TABLE_SAVED_MS_PER_DAY if floor is None else float(floor))} of query time a day")
    if (obj.get("targets") or {}).get("warehouse_serial"):
        out.append("the model reads only Publisher's own DuckDB, which runs one query at a time: a surface's "
                   "open time is the sum of its queries")
    if tier == "estimate":
        out.append("which queries a rollup answers follows the router's grain rule, and which "
                   "measures it can merge (a sum, count(), min, max, and arithmetic over them) "
                   "is read from the model's text; a dry run or a build is the router's own word")
    return out


COUNT_GIVENS = 3        # how many of a gated source's given values a count is asked for


def differs_by_given(source: str, obj: dict[str, Any] | None) -> bool:
    """Whether the rows a caller sees of `source` depend on its givens; assumed so with no model text to read."""
    gated = (obj or {}).get("gated_sources")
    return gated is None or source in gated


def given_sets(rows: list[dict[str, Any]], source: str,
               obj: dict[str, Any] | None = None) -> tuple[list[dict[str, Any] | None], int]:
    """The givens to count `source` with, and how many different ones its queries carry. A source with an access
    gate refuses a query that carries none (403), and shows each caller its own rows, so it is counted for the
    COUNT_GIVENS values that run most. Any other source holds the same rows for every one, so one does."""
    runs: dict[str, int] = {}
    for r in rows:
        if (r.get("shape") or {}).get("sourceName") == source or source in joined_sources(r, obj or {}):
            k = json.dumps(r.get("givens") or None, sort_keys=True)
            runs[k] = runs.get(k, 0) + (r.get("count") or 1)
    sets = [json.loads(k) for k in sorted(runs, key=lambda k: (k == "null", -runs[k], k))] or [None]
    varies = len(sets) > 1 and differs_by_given(source, obj)
    return sets[:COUNT_GIVENS if varies else 1], len(sets) if varies else 1


def givens_said(sets: list[dict[str, Any] | None], of: int, source: str, obj: dict[str, Any] | None) -> str:
    """Which given values a count was asked for, in words, or "" when no value matters."""
    if not differs_by_given(source, obj):
        return ""
    said = "; ".join(" ".join(f"{k}={json.dumps(v)}" for k, v in sorted(g.items())) if g else "no givens" for g in sets)
    return "" if sets == [None] else f"counted with {said}" + (f", {len(sets)} of {of} given values" if of > 1 else "")


def first_where(text: str | None, source: str) -> str | None:
    """The condition a query's first stage reads its source under: its `where:` as written, "" with none. None when
    the text does not show it (a named view, a refinement, a query on another name)."""
    code = rules.code_only(text or "")
    m = re.match(rf"\s*run\s*:\s*{re.escape(source)}\s*->\s*\{{", code)
    if not m:
        return None
    depth, at, body = 0, m.end(), code[m.end():]
    marks: list[tuple[int, int, str]] = []          # each clause of the stage itself: start, end of its head, name
    for tok in re.finditer(r"'(?:[^'\\]|\\.)*'|[{}()\[\]]|\b([a-z_]+)\s*:(?!:)", body):
        if tok.group(0) in ("{", "(", "["):
            depth += 1
        elif tok.group(0) in ("}", ")", "]"):
            if depth == 0:
                at = tok.start()
                break
            depth -= 1
        elif tok.group(1) and depth == 0:
            marks.append((tok.start(), tok.end(), tok.group(1)))
    else:
        return None
    ends = [x[0] for x in marks[1:]] + [at]
    return ", ".join(body[s:e].strip().rstrip(";,").strip() for (_, s, n), e in zip(marks, ends) if n == "where")


def grain_groups(source: str, grain: list[str], per_group: str, over: str) -> list[str]:
    """The queries, best first, that group `source` by `grain`, work out `per_group` for each group, then `over`
    the groups, in one row.

    The grain is declared as dimensions in a refinement of the source (`run: s extend { dimension: g0__ is SUB_ID }
    -> {...}`): a grain often holds a raw column a distinct count reads (`count(SUB_ID)`), which an `internal: *`
    model hides from a query's `group_by` (400 "'SUB_ID' is internal") but lets an extension of the source use. A
    server that refuses the refinement is asked the plain `group_by` next."""
    names = ", ".join(f"g{i}__" for i in range(len(grain)))
    by = ", ".join(f"g{i}__ is {g}" for i, g in enumerate(grain))
    return [f"run: {source} extend {{ dimension: {by} }} -> {{ group_by: {names}; aggregate: {per_group} }} "
            f"-> {{ aggregate: {over} }}",
            f"run: {source} -> {{ group_by: {by}; aggregate: {per_group} }} -> {{ aggregate: {over} }}"]


class Counter:
    """Asks the live server a count, one row an answer. `known` keeps each answer by its question, in `cache`."""

    def __init__(self, cfg: Any, rows: list[dict[str, Any]], cache: pathlib.Path | None,
                 obj: dict[str, Any] | None) -> None:
        self.cfg, self.rows, self.cache, self.obj = cfg, rows, cache, obj
        self.known: dict[str, Any] = json.loads(cache.read_text()) if cache and cache.is_file() else {}
        self.model_of: dict[str, Any] = {}
        for r in rows:
            src = (r.get("shape") or {}).get("sourceName")
            if src and src not in self.model_of:
                self.model_of[src] = r.get("modelPath")
        # A source read only through a join is counted through the model file of
        # a query that joins it.
        for r in rows:
            for src in joined_sources(r, obj or {}):
                self.model_of.setdefault(src, r.get("modelPath"))
        # Any other source is asked through the model most queries use: a package may have no index.malloy.
        used = collections.Counter(r["modelPath"] for r in rows if r.get("modelPath"))
        self.model = used.most_common(1)[0][0] if used else "index.malloy"

    def ask(self, source: str, tries: list[str], givens: dict[str, Any] | None,
            errs: list[str]) -> dict[str, Any] | None:
        """The first row the first of `tries` that runs answers, or None, each reason in `errs`. An answer with no
        row in it (a body rows_from_result could not read) is a failed count, never a count of None."""
        from boxes import measure_replay
        model, file_of = self.model_of.get(source) or self.model, vars(self.cfg).get("file_of")
        model = file_of(source, model) if file_of else model
        if not model:
            errs.append(f"no model file that is served lets a query read {source}")
            return None
        for q in tries:
            got = (vars(self.cfg).get("send") or measure_replay.timed_query)(
                                             self.cfg.model_publisher(), self.cfg.get("model", "environment"),
                                             self.cfg.get("model", "package"), model, q,
                                             givens=givens, version=getattr(self.cfg, "target_version", None),
                                             sign_in=getattr(self.cfg, "sign_in", None) or measure_replay.token_sign_in())
            if got["error"]:                # one failed count leaves that table unknown
                errs.append(got["error"])
                continue
            if got["rows"] and isinstance(got["rows"][0], dict) and all(v is not None for v in got["rows"][0].values()):
                return got["rows"][0]
            errs.append("the answer held no row count")
        return None

    def key(self, *parts: Any, givens: dict[str, Any] | None = None) -> str:
        return "|".join([str(self.cfg.get("model", "package")), *map(str, parts),
                         *([json.dumps(givens, sort_keys=True)] if givens else [])])

    def save(self) -> None:
        if self.cache:
            self.cache.parent.mkdir(parents=True, exist_ok=True)
            self.cache.write_text(json.dumps(self.known, indent=1, sort_keys=True) + "\n")


def count_rows(cfg: Any, rows: list[dict[str, Any]], tables: list[dict[str, Any]],
               cache: pathlib.Path | None = None, obj: dict[str, Any] | None = None) -> list[str]:
    """Count each candidate table's rows with one one-row query on the live
    source: the groups of a rollup's grain (grain_groups), or the source's rows for a stored
    copy. Each count scans about what the build would, so it is not free: a
    count is kept in `cache` (by package, source, grain and givens) and not repeated.
    Delete the file to count again after the data changes. Sets `rows` on
    each table; returns what failed.

    A count carries the workload's givens (given_sets). A gated source counted for some of its callers holds at
    least the most any of them sees, and `rows_method` says which were asked. The one query that counts a stored
    copy also counts the rows each live query on it reads (`reads`), which narrow_copies compares.

    A grain no form can count (a `private` field, which not even an
    extension may use) has rows unknown, never its source's rows: taking the
    source's rows as its own made row_grain_rollups drop it as a row-grain
    rollup, when its groups may be far fewer. The source's rows are kept as
    `rows_at_most`. A table whose count failed is marked `rows_count_failed`,
    so it is never taken for a small one, and is in what this returns."""
    c = Counter(cfg, rows, cache, obj)
    failed = []
    for t in tables:
        if t.get("rows") is not None:
            continue
        src, grain = t["source"], t.get("grain") or []
        whole = f"run: {src} -> {{ aggregate: rows__ is count() }}"
        rollup = t["kind"] == "rollup" and bool(grain)
        sets, of = given_sets(rows, src, obj)
        counts, errs, cached = [], [], True
        for givens in sets:
            wheres = {} if t["kind"] != "materialized" else {
                str(r["qid"]): w for r in rows if rules.kind(r) == rules.LIVE
                and (r.get("shape") or {}).get("sourceName") == src and (of == 1 or (r.get("givens") or None) == givens)
                for w in [first_where(r.get("query"), src)] if w is not None}
            key = c.key(t["kind"], src, *grain, givens=givens)
            got = c.known.get(key)
            # An entry an older count wrote when the grain could not be counted
            # holds its source's rows, not the grain's: count it again.
            if isinstance(got, dict) and "could not be counted" in str(got.get("method")):
                got = None
            got = got if isinstance(got, dict) or got is None else {"rows": got}
            if got is None or set(wheres) - set(got.get("reads") or {}):
                cached = False
                tries = grain_groups(src, grain, "n__ is count()", "rows__ is count()") if rollup else [whole]
                if wheres:
                    each = ", ".join(f"r{i}__ is count()" + (f" {{ where: {w} }}" if w else "")
                                     for i, w in enumerate(wheres.values()))
                    tries = [f"run: {src} -> {{ aggregate: rows__ is count(), {each} }}", whole]
                row = c.ask(src, tries, givens, errs)
                got = None if row is None else {"rows": row["rows__"], **(
                    {"reads": {q: row[f"r{i}__"] for i, q in enumerate(wheres)}} if "r0__" in row else {})}
                if got:
                    c.known[key] = got if got.get("reads") else got["rows"]
            if got:
                counts.append(got)
        if counts:
            t["rows"] = max(x["rows"] for x in counts)
            for x in counts:
                t.setdefault("reads", {}).update(x.get("reads") or {})
            t["reads"] = t.get("reads") or None
            seen = givens_said(sets, of, src, obj)
            if seen:
                t["rows_method"] = f"at least: {seen}: " + ", ".join(f"{x['rows']:,}" for x in counts)
            else:
                t["rows_method"] = "counted"
            t["rows_method"] += " (cached)" if cached else ""
            if t["reads"] is None:
                del t["reads"]
            continue
        t["rows"], t["rows_count_failed"] = None, True
        t["rows_method"] = "not counted (the grain could not be counted)"
        if rollup:
            # The most groups it can have, said beside it, never as its rows.
            t["rows_at_most"] = (c.ask(src, [whole], sets[0], errs) or {}).get("rows__")
        failed.append(f"{src} [{', '.join(grain)}]: {errs[0]}"
                      + (f"; kept with rows unknown (at most its source's {t['rows_at_most']:,})"
                         if t.get("rows_at_most") is not None else "; kept with rows unknown"))
    c.save()
    return failed


KEY_FIELDS_TRIED = 20


def key_fields(cfg: Any, rows: list[dict[str, Any]], t: dict[str, Any]) -> list[str]:
    """The fields that may complete a lookup table's key: those other queries on its source read, then the source's
    own dimensions as the server compiled it (a raw column is in no text), at most KEY_FIELDS_TRIED."""
    from check_findable import current_entities  # noqa: E402
    read_ = {f for r in rows if (r.get("shape") or {}).get("sourceName") == t["source"] for f in dims(r["shape"])}
    try:
        got, _ = current_entities(cfg.model_publisher(), cfg.get("model", "environment"), cfg.get("model", "package"))
    except (OSError, ValueError):
        got = None
    own = {e.split(":", 1)[1] for e in (got or {}).get(t["source"]) or [] if e.startswith("dimension:") and "." not in e}
    figures = {m["field"] for m in t["lookup"]["measures"].values()}
    return [f for f in [*sorted(read_), *sorted(own - read_)] if f not in t["grain"] and f not in figures][:KEY_FIELDS_TRIED]


def count_shared_keys(cfg: Any, rows: list[dict[str, Any]], found: list[dict[str, Any]],
                      cache: pathlib.Path | None = None, obj: dict[str, Any] | None = None) -> None:
    """Set `rows` (how many keys) and `source_rows` on each key the report names, with one query a key, kept in
    `cache` as count_rows keeps its own. `failed` says why a key has none."""
    c = Counter(cfg, rows, cache, obj)
    for k in found[:shared_keys.SHOWN]:
        givens = given_sets(rows, k["source"], obj)[0][0]
        name, errs = c.key("shared_key", k["source"], *k["key"], givens=givens), []
        got = c.known.get(name) or c.ask(k["source"], grain_groups(
            k["source"], k["key"], "per_key__ is count()", "keys__ is count(), rows__ is per_key__.sum()"), givens, errs)
        if got:
            c.known[name] = got
            k["rows"], k["source_rows"] = got["keys__"], got["rows__"]
        else:
            k["failed"] = "; ".join(errs) or "no answer"
    c.save()


def check_lookup_keys(cfg: Any, rows: list[dict[str, Any]], tables: list[dict[str, Any]],
                      cache: pathlib.Path | None = None, obj: dict[str, Any] | None = None) -> None:
    """Whether each lookup table's grain is the full key: the most rows any key holds must be 1. One query a table
    (and per given value counted) says that and how many keys there are; a second, only when it is not, asks which
    other field the source's queries or its model name would complete the key alone (as many different values as
    rows in every key). Sets `rows` on the table and `most`, `seen_by`, `completes` or `failed` on its `lookup`."""
    c = Counter(cfg, rows, cache, obj)
    for t in tables:
        src, grain, lk = t["source"], t["grain"], t["lookup"]
        sets, of = given_sets(rows, src, obj)
        errs: list[str] = []
        got = []
        for givens in sets:
            key = c.key("lookup-key", src, *grain, givens=givens)
            if key not in c.known:
                row = c.ask(src, grain_groups(src, grain, "n__ is count()", "rows__ is count(), most__ is n__.max()"),
                            givens, errs)
                other = key_fields(cfg, rows, t) if row and row["most__"] > 1 else []
                if other:
                    each = ", ".join(f"d{i}__ is count({f})" for i, f in enumerate(other))
                    short = ", ".join(f"s{i}__ is count() {{ where: n__ != d{i}__ }}" for i in range(len(other)))
                    gaps = c.ask(src, grain_groups(src, grain, f"n__ is count(), {each}", short), givens, [])
                    row["completes"] = [f for i, f in enumerate(other) if gaps and gaps[f"s{i}__"] == 0]
                if row:
                    c.known[key] = row
            if key in c.known:
                got.append(c.known[key])
        if not got:
            lk["failed"] = errs[0]
            continue
        t["rows"], lk["most"] = max(x["rows__"] for x in got), max(x["most__"] for x in got)
        lk["seen_by"] = givens_said(sets, of, src, obj) or None
        t["rows_method"] = f"at least: {lk['seen_by']}" if lk["seen_by"] else "counted"
        broken = [set(x.get("completes") or []) for x in got if x["most__"] > 1]
        lk["completes"] = sorted(set.intersection(*broken)) if broken else []
    c.save()


# A stored copy of a table past SMALL_TABLE_ROWS is not proposed when no query reads this share of its rows: a query
# that reads a tenth of a large table live would scan all of the copy.
FULL_COPY_READ_SHARE = 0.1


def narrow_copies(tables: list[dict[str, Any]], rows: list[dict[str, Any]],
                  obj: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The tables without each proposed full copy whose queries read a small part of a much larger table, and those
    left out, each with its figures. Only a copy whose every live query was counted (`reads`) is left out."""
    large = obj.get("small_table_rows") or costmodel.SMALL_TABLE_ROWS
    kept, dropped = [], []
    for t in tables:
        on = [str(r["qid"]) for r in rows if rules.kind(r) == rules.LIVE
              and (r.get("shape") or {}).get("sourceName") == t.get("source")]
        reads = t.get("reads") or {}
        if (t.get("kind") != "materialized" or t.get("tier") != "estimate" or (t.get("rows") or 0) <= large
                or not on or set(on) - set(reads)
                or max(reads[q] for q in on) >= FULL_COPY_READ_SHARE * t["rows"]):
            kept.append(t)
            continue
        most = max(on, key=lambda q: reads[q])
        dropped.append({"name": table_name(t), "source": t["source"], "rows": t["rows"], "most_read": reads[most],
                        "why": (f"a full stored copy of {t['source']} would hold {t['rows']:,} rows, and the query that "
                                f"reads the most of them ({most}) reads {reads[most]:,} ({reads[most] / t['rows']:.2%}). "
                                f"Rule: no full copy over {large:,.0f} rows unless a query reads at least "
                                f"{FULL_COPY_READ_SHARE:.0%} of it. Store a rollup, or a source holding only the "
                                f"rows the queries read")})
    return kept, dropped


# A proposed rollup that keeps at least this share of its source's rows
# aggregates almost nothing (a grain that holds a per-row key, such as a
# request id). Its build and storage are a stored copy's, and a stored copy of
# the source answers every query it does.
ROW_GRAIN_SHARE = 0.5


def row_grain_rollups(tables: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The tables without each proposed rollup at about its source's row
    grain, and those left out, each with its rows, its source's rows and why.
    Its source's rows are a stored copy's count. A rollup a person or a dry
    run named is kept: only a proposal is dropped. So is one whose grain
    could not be counted (rows unknown): its source's rows are only the most
    groups it can have, and dropping it on that bound threw away rollups a
    tenth of their source's size (uncounted_rollups says it in the report)."""
    source_rows = {t["source"]: t["rows"] for t in tables
                   if t.get("kind") == "materialized" and t.get("rows")}
    kept, dropped = [], []
    for t in tables:
        rows = t.get("rows")
        whole = source_rows.get(t.get("source"))
        if (t.get("kind") != "rollup" or t.get("tier") != "estimate" or not rows or not whole
                or rows < ROW_GRAIN_SHARE * whole):
            kept.append(t)
            continue
        dropped.append({"name": table_name(t), "source": t["source"], "rows": rows, "source_rows": whole,
                        "why": (f"a rollup of {t['source']} by {', '.join(t.get('grain') or [])} "
                                f"has {rows:,} groups, and {t['source']} has {whole:,} rows"
                                f": it keeps about one row per row and aggregates nothing. Its build and "
                                f"storage are a stored copy's, which answers every query it would. Not "
                                f"proposed")})
    return kept, dropped


def uncounted_rollups(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each rollup kept with rows unknown because its grain could not be
    counted, for the report: a forecast on it reads no gain, so a person
    who wants it weighed counts it another way and passes --tables."""
    return [{"name": table_name(t), "source": t["source"], "grain": list(t.get("grain") or []),
             "rows_at_most": t.get("rows_at_most")}
            for t in tables if t.get("kind") == "rollup" and t.get("rows_count_failed")]


def hand_tables(given: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The tables a person wrote in a --tables file: the candidates the
    search chooses from. One that names the queries it answers (`answers`)
    is a new source the queries are rewritten to read, so a model change;
    one on a source the model has is an annotation on the model as it is.
    `model_change` set in the file wins either way."""
    return [{"tier": "hand", "grain": [], "measures": [], "model_change": t.get("answers") is not None, **t}
            for t in given]


def one_row_results(results: list[str], defs: dict[str, dict[str, dict[str, Any]]]) -> str:
    """Those of these stored results (`view:<source>.<name>`, `query:<name>`) that group by nothing, and why no
    table of one is ever read; empty when there is none."""
    bad = [k.replace(":", " ", 1) for k in results for kind, _, name in [k.partition(":")]
           if (defs["views" if kind == "view" else "queries"].get(name) or {}).get("one_row")]
    return f"{', '.join(bad)}: {ONE_ROW_WHY}" if bad else ""


def classify_rows(rows: list[dict[str, Any]], repo: pathlib.Path | None, obj: dict[str, Any]) -> None:
    """Mark each replayed query with what a rollup cannot hold of it
    (`unmergeable`), its measures that are `lookup`s, whether it counts distinct values (`distinct_count`),
    and the fields a grain needs to hold its distinct counts (`needs_grain`).
    Each query is read against its own source's measures, so a name two
    sources define differently is judged by the one the query ran on. Sets
    what proposed_tables reads on `obj`."""
    kinds = measure_kinds(repo)
    by_src = source_measure_kinds(repo)
    read_as = {s: lookups.read(d) for s, d in source_measure_defs(repo).items()}
    on = bool(obj.get("rollup_distinct_counts"))
    distinct = distinct_needs(repo) if on else {}
    distinct_src = source_distinct_needs(repo) if on else {}
    # What a server said of a measure (predict's `refused`) beats what its text looks like.
    for (src, name), keys in (obj.get("refused_measures") or {}).items():
        need = distinct_src.setdefault(src, {}).get(name, set())
        distinct_src[src][name] = None if keys is None or need is None else need | keys
        by_src.setdefault(src, {})[name] = by_src.get(src, {}).get(name) or "read through a join"
    # What a rollup may hold, for proposed_tables: the model's own measures,
    # mergeable ones, and a distinct count only with its field in the grain.
    obj["measure_kinds"], obj["distinct_needs"] = kinds, distinct
    obj["source_measure_kinds"], obj["source_distinct_needs"] = by_src, distinct_src
    for r in rows:
        src = (r.get("shape") or {}).get("sourceName")
        # A name the source's text does not show (declared in a file this
        # reading missed) keeps the name-wide reading.
        k = {**kinds, **by_src.get(src, {})}
        d = {**distinct, **distinct_src.get(src, {})}
        listed = (r.get("shape") or {}).get("measures") or []
        found = {m: v for m, v in read_as.get(src, {}).items() if m in listed}
        if found and all(m in found or not k.get(m) for m in listed):
            grains = [set(g) for s_, g in (obj.get("declared") or {}).get("rollups") or [] if s_ == src]
            if all(lookups.written(v) for v in found.values()) and any(dims(r.get("shape")) <= g for g in grains):
                k.update(dict.fromkeys(found))       # the model already has its rollup
            else:
                r["lookup"] = found
        r["unmergeable"] = unmergeable(r.get("shape"), k)
        # A stored copy reads a distinct count far slower than a sum
        # (costmodel.stored_read_ms), so the forecast needs to know.
        r["distinct_count"] = any("distinct count" in w for w in r["unmergeable"])
        if d and r["unmergeable"] and not r.get("lookup"):
            # A rollup keeping one row per counted value can hold a distinct
            # count (Publisher #2140): the query is in reach when every measure
            # it needs resolves to fields a grain can carry.
            # The path report lists, among a query's measures, a joined field
            # a filtered measure reads (`checklist_count { where:
            # species.is_raptor }` gives `species.is_raptor`). It is no
            # measure, so reading it as one left the query NOT_MERGEABLE
            # where the server says DISTINCT_NOT_IN_GRAIN (rollup_plan.ts,
            # rollupMeasureOf): the grain needs it to apply the filter, like
            # the counted field. A dotted name that is a measure of some
            # source is read as that measure, as before.
            named = set(k) | {n for defs in by_src.values() for n in defs}
            filters = [m for m in listed if "." in m and m.split(".")[-1] not in named]
            ms = [m.split(".")[-1] for m in listed if m not in filters]
            got = [d.get(m) for m in ms]
            if ms and all(g is not None for g in got):
                r["needs_grain"] = sorted(set().union(*got) | set(filters))
                r["unmergeable"] = []


def read_model(obj: dict[str, Any], repo: pathlib.Path | None, text: pathlib.Path | None, target_model: str | None) -> None:
    """Put in `obj` what the model's files say: `repo` is the model, `text` the folder the tables are built from."""
    obj["joins"] = model_joins(repo)
    # The package's reports, so a query run with a report's path is read as
    # one of its tiles (domains.py).
    obj["reports"] = sorted(domains.report_paths(repo))
    obj["declared"] = declared_tables(repo)
    # The text the tables are built from: a --candidate is its own copy, whose
    # imports and extends can differ from the base's (FeederWatch's first
    # candidate lacked the import its base had gained later, and the
    # prediction read the base and found nothing).
    obj["extends"] = model_extends(text)
    # Which rollups inherit a where: from a file the target model does not
    # import (predicted_refusals: inherited_filter_unverified).
    obj["source_filters"] = source_filters(text)
    obj["target_model"] = target_model
    obj["gated_package"] = bool(text) and access_gates.gated(access_gates.model_files(text))
    imports = model_imports(text, obj["target_model"])
    obj["target_imports"] = None if imports is None else sorted(imports)
    # Whether the target model limits what it publishes with an `export { }`:
    # a stored result's named query must then be added to it, or it is
    # `unreachable` and the build skips it ("materializes nothing").
    target_file = (text / obj["target_model"]) if text and obj["target_model"] else None
    obj["target_exports"] = bool(target_file and target_file.is_file() and re.search(
        r"^\s*export\s*\{", rules.code_only(target_file.read_text()), re.M))
    obj["join_aliases"] = join_aliases(repo)
    obj["extract_model"] = extracts.read_model(repo)
    # The model's named views and queries, and the sources a stored result is
    # never built over (stored_results).
    obj["model_definitions"] = model_definitions(repo)
    obj["gate_refusals"] = gate_refusals(repo)
    obj["gated_sources"] = gated_sources(repo)
    obj["gate_fields"] = gate_fields(repo)


def predict(rows: list[dict[str, Any]], repo: pathlib.Path, target_model: str, publisher: str, environment: str, package: str,
            version: str | None = None, sign_in: str = "", refused: Any = None, table_read_ms: float | None = None,
            send: Any = None, file_of: Any = None, store: str = "warehouse", unread: Any = ()) -> dict[str, Any]:
    """What `simulate --from ... --count-rows` works out for tables in one place, for a caller that
    holds the timed rows and wants no file written: `options`, `predictions` and `result_skips`. `store` is the place:
    "warehouse" for tables in the source's own warehouse (rollups, stored copies and stored results; lookups, shared keys
    and extracts are left out), or "managed" for the tables one `#(extract)` line keeps in managed storage
    (managed_tables), where `table_read_ms` is how long a small table there takes to read, and `unread` holds the
    queries of the run that are not among `rows` (`qid`, `query`, `modelPath`): a copy has to answer those too.
    `refused` asks a server which measures of these tables it will not store at their grain
    ((source, measure) -> the fields the grain needs, or None): the tables are then proposed again with what it said.
    `table_read_ms` is how long a small table takes to read here, when the built-in 40 is not it. `send` sends each count in place of
    measure_replay.timed_query. `file_of` gives the model file to count a source through ((source, the file it would go to) -> a file, or
    None: no file can ask for that source, so it is not counted)."""
    cfg = config.Config(repo, None, {"model": {"environment": environment, "package": package, "publisher": publisher, "repo": str(repo)},
                                     "performance": {"objective": "latency", "serving": "warehouse", **({"table_read_ms": table_read_ms} if table_read_ms else {})}},
                        {"targetModelPath": target_model})
    cfg.target_version, cfg.sign_in, cfg.send, cfg.file_of = version, sign_in, send, file_of
    rows, obj = timed_rows(rows)[0], objective(cfg)
    obj.update(probe_gaps={}, propose_extracts=False)
    read_model(obj, repo, repo, target_model)
    if store == "managed":
        obj["refused_measures"] = {}
        classify_rows(rows, repo, obj)
        tables = managed_tables(rows, obj, repo, unread)
        count_rows(cfg, rows, [t for t in tables if t["kind"] == extracts.KIND], None, obj)
        opts, preds = options(rows, tables, obj, False)
        return {"options": opts, "predictions": preds, "result_skips": obj.get("result_skips") or []}
    known: dict[tuple[str, str], set[str] | None] = {}
    for _ in range(4):      # a wider grain can bring in a measure that was not asked about
        obj["refused_measures"] = known
        classify_rows(rows, repo, obj)
        tables = block_tables(proposed_tables(rows, obj), rules.string_gate_blocks(rows))
        new = {k: v for k, v in (refused(tables) if refused else {}).items() if k not in known or known[k] is not None and v != known[k]}
        if not new:
            break
        known = {**known, **{k: None if v is None else v | (known.get(k) or set()) for k, v in new.items()}}
    predicted_refusals(tables, obj)
    for t in tables if obj.get("refused_fields") else []:
        t.setdefault("refused_fields", obj["refused_fields"])
    if any(rules.kind(r) != rules.LIVE for r in rows) and not simulated_replay(rows, {}):
        obj["measured"] = {q: [got] for q, got in costmodel.measured_reads(rows, "timed").items()}
    obj["stored_reads"] = rules.stored_read_evidence({"timed": rows})
    count_rows(cfg, rows, tables, None, obj)
    tables = row_grain_rollups(narrow_copies(tables, rows, obj)[0])[0]
    added = stored_results(rows, tables, obj, ad_hoc=False)
    predicted_refusals(added, obj)
    opts, preds = options(rows, tables + added, obj, False)
    return {"options": opts, "predictions": preds, "result_skips": obj.get("result_skips") or []}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", required=True)
    ap.add_argument("--from", dest="from_run", help="the query replay to simulate against")
    ap.add_argument("--candidate", type=pathlib.Path,
                    help="an edited package directory, dry-run published to read its tables")
    ap.add_argument("--served",
                    help="a query replay of the candidate on a server that simulates "
                         "materialization: which queries each table answers is read from it "
                         "(exact) instead of the grain rule")
    ap.add_argument("--blocked-by", action="append", default=[],
                    help="a replay whose path reports passed over a table for a string comparison it "
                         "cannot prove (ROW_LEVEL_GATE): no table is proposed on that source again "
                         "(repeatable; the --from and --served replays are always read)")
    ap.add_argument("--server-log", action="append", default=[], type=pathlib.Path,
                    help="the log of the Publisher the replay ran on: a source whose collation probe it "
                         "logs as failed has each query comparing its strings forecast live (repeatable)")
    ap.add_argument("--gates", action="store_true",
                    help="only say which sources no table or extract can be built over because of an access gate, "
                         "and what would change it: read from the model's text, before any replay")
    ap.add_argument("--check", help="a simulation's label, to compare with --against")
    ap.add_argument("--against", help="with --check: a replay of the built candidate")
    ap.add_argument("--option", help="with --check: the option to compare (default: the first "
                                     "after the baseline)")
    ap.add_argument("--calibrate", type=pathlib.Path,
                    help="a check file (simulations/<sim>/check-<replay>.json): use what it "
                         "measured for table_read_ms and the build time")
    ap.add_argument("--measured", action="append", default=[],
                    help="a replay of built tables: use what it measured for the queries a table "
                         "answered there (repeatable; default: every such replay in the workdir, "
                         "newest first)")
    ap.add_argument("--tables", type=pathlib.Path,
                    help="a JSON list of tables to score instead of proposing rollups: each "
                         "{kind: rollup|materialized, source, grain, measures, rows?, name?, "
                         "answers?}. For tables a model change adds, written by hand; `answers` "
                         "lists the qids the change rewrote to read the table; `requires` names the tables it is "
                         "built on")
    ap.add_argument("--count-rows", action="store_true",
                    help="count each candidate's rows with one query on the live source (not free: "
                         "each scans about what its build would)")
    ap.add_argument("--reconcile-jobs", action="store_true",
                    help="with --check: compare the bytes the replay's calls reported with "
                         "BigQuery's job log (INFORMATION_SCHEMA.JOBS, matched on the query_id "
                         "label, else on the tables each job read and when). Read-only, and billed "
                         "as one small query. Needs direct BigQuery "
                         "access: through a proxy it skips and says why, unless --bq-project names a project to "
                         "read the log from directly")
    ap.add_argument("--bq-region", default="us",
                    help="the region of the job log --reconcile-jobs reads (default us)")
    ap.add_argument("--extracts", action="store_true",
                    help="kept for older commands: extracts are proposed whenever [performance] "
                         "serving is lake or either (an extract of each source the live queries "
                         "read: a copy of the columns they use in the lake). Refused when serving "
                         "is warehouse, which allows no extract")
    ap.add_argument("--dry-run-bytes", action="store_true",
                    help="ask BigQuery, by a dry run (free; reads nothing), what each workload query "
                         "and each table's build would scan. Needs direct BigQuery access: through a "
                         "proxy it skips and says why, unless --bq-project names a project")
    ap.add_argument("--bq-project",
                    help="with --dry-run-bytes or --reconcile-jobs: the project to bill, when the "
                         "connection names none. Through a proxy, bq sends the dry runs and the "
                         "job-log read to this project directly, never through the proxy")
    ap.add_argument("--answers", action="store_true",
                    help="propose a stored result for every live query, not only the slow ones no "
                         "rollup or copy serves (each a model change: #(materialize) on the view or "
                         "named query it calls, or a named query it is rewritten to call)")
    ap.add_argument("--rewrite-callers", action="store_true",
                    help="also propose a stored named query for each slow ad hoc query nothing else "
                         "serves: the query becomes `query: <name> is ...` with #(materialize), and "
                         "its callers run it by name. A model change and a change to every caller; "
                         "confirm it with the rewritten workload (improve-latency.md, "
                         "\"Rewriting callers\")")
    ap.add_argument("--rewritten-workload", type=pathlib.Path, default=None, metavar="FILE",
                    help="with --candidate: the workload as the candidate's callers send it, so a "
                         "stored named query or view it declares matches the rewritten calls "
                         "(the same qids as the replay)")
    ap.add_argument("--no-answers", action="store_true",
                    help="propose no stored result (on by default for each slow live query no rollup "
                         "or copy serves; [performance] stored_results = false does the same)")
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
        against_rows = read_replay(runs / a.against)
        if simulated_replay(against_rows, meta):
            raise SystemExit(f"Invalid --against {a.against}: it is a replay under simulated "
                             f"materialization, which times every table on live, so it measured no "
                             f"table read to check a forecast against. Fix: build the option and "
                             f"replay it with simulation off, then --against that replay")
        got = check(sim, against_rows,
                    (meta.get("materialization") or {}).get("builds"), a.option, a.against, meta,
                    min_delta_ms=speed_rules.min_delta_of(cfg))
        got["against"] = a.against
        import reconcile_jobs   # only this check reads the warehouse's own job log
        if a.reconcile_jobs:
            # Optional, read-only: the bytes the calls reported beside what
            # BigQuery's job log says they processed and billed. Every query
            # that ran is passed, so each job can be tied to its call; the
            # summary has when the source counts ran. A replay that kept no
            # call times ended by the time its results were written.
            replay_dir = runs / a.against
            try:
                summary = json.loads((replay_dir / "summary.json").read_text())
            except (OSError, ValueError):
                summary = {}
            results = replay_dir / "results.jsonl"
            ended = datetime.datetime.fromtimestamp(results.stat().st_mtime, datetime.timezone.utc).isoformat()
            got["jobs_reconcile"] = reconcile_jobs.run(
                cfg.model_publisher(), cfg.get("model", "environment"), cfg.get("model", "package"),
                config.read_jsonl(results), a.bq_region, a.bq_project, meta.get("started"),
                counts=summary.get("source_rows_calls"), ended=ended)
        out = sims / a.check / f"check-{a.against}.json"
        out.write_text(json.dumps(got, indent=1))
        for line in reconcile_jobs.lines(got.get("jobs_reconcile")):
            print(line)
        print("\n".join(check_report(got, sim, a.against, out)))
        return 0 if not got["coverage_wrong"] else 1
    if a.gates:
        obj = objective(cfg)
        print(serving_line(obj))
        print(freshness_line(obj))
        repo = pathlib.Path(cfg.get("model", "repo") or "")
        if not cfg.get("model", "repo") or not repo.is_dir():
            raise SystemExit("--gates reads the model's text, and [model] repo names no folder. Fix: set [model] repo")
        refused = gate_refusals(repo)
        warehouse, lake = proposes(obj)
        lines = gate_lines(refused, sorted(refused["stored"]) if warehouse else [],
                           sorted(refused["extract"]) if lake else [])
        print("\n".join(lines) or "no access gate stops a table or an extract on any source")
        print("this is an estimate read from the model's text: the dry run and the load are what refuse")
        return 0
    if not a.from_run:
        raise SystemExit("--from <replay label> is required")
    obj = objective(cfg)
    if a.calibrate:
        obj = calibrate(obj, a.calibrate, runs)
    rows = read_replay(runs / a.from_run)
    missing = [str(p_) for p_ in a.server_log if not p_.is_file()]
    if missing:
        raise SystemExit(f"Invalid --server-log: expected a Publisher log file, got {', '.join(missing)}, "
                         f"which does not exist. Fix: --server-log <server root>/publisher.log")
    obj["probe_gaps"] = probe_gaps(a.server_log)
    for r in rows if obj["probe_gaps"] else []:
        r["compares"] = compared_fields(r, runs / a.from_run)
    repo = cfg.get("model", "repo")
    if repo and not pathlib.Path(repo).is_dir():
        # Without the model's text every measure reads as one a rollup can
        # hold, which proposes rollups the router refuses.
        raise SystemExit(f"Invalid eval.toml on 'model.repo': expected the model's directory, "
                         f"got {repo}, which does not exist. Fix: repo = \"../my-model\", "
                         f"relative to eval.toml")
    root = pathlib.Path(repo) if repo else None
    read_model(obj, root, pathlib.Path(a.candidate) if a.candidate else root, cfg.set_meta.get("targetModelPath"))
    if a.extracts and obj.get("table_storage") == "warehouse":
        raise SystemExit("Invalid --extracts: [performance] serving is \"warehouse\", which keeps "
                         "every table in the source's own warehouse, and an extract lives in the lake. "
                         "Fix: drop --extracts, or set serving = \"either\" (or \"lake\") "
                         "if the owner allows tables outside the warehouse")
    obj["propose_extracts"] = a.extracts
    if a.no_answers and a.answers:
        raise SystemExit("Invalid --answers with --no-answers: one proposes a stored result for every "
                         "live query, the other none. Fix: drop one")
    if a.no_answers:
        obj["stored_results"] = False
    if not repo:
        print("note: no [model] repo, so every measure is assumed one a rollup can hold; "
              "set it to read which cannot (distinct counts, averages)", file=sys.stderr)
    classify_rows(rows, pathlib.Path(repo) if repo else None, obj)
    errors: list[str] = []
    old_forms: list[str] = []
    legacy: list[str] = []
    if a.candidate:
        # The edit is the candidate against the model it was copied from.
        # An annotation it adds that is never allowed stops here; one the
        # model already had is reported, not refused.
        checked = rules.check_annotations(model_text(pathlib.Path(repo) if repo else None),
                                          model_text(a.candidate))
        if checked["refused"]:
            raise SystemExit(f"Invalid --candidate {a.candidate}: " + " ".join(checked["refused"])
                             + " (an annotation is added when [model] repo does not hold it)")
        legacy = checked["legacy"]
        in_place = not repo or pathlib.Path(repo).resolve() == a.candidate.resolve()
        before = access_gates.last_commit(a.candidate) if in_place else access_gates.model_files(pathlib.Path(repo))
        after = access_gates.model_files(a.candidate)
        if why := access_gates.refusal(before, after):
            raise SystemExit(f"Invalid --candidate {a.candidate}: {why}")
        obj["edit_tables"] = edit_tables(before or {}, after)
        # Said, not refused: the model may have had it before the edit. R refuses one the edit adds (option_checks).
        never_read = one_row_results(declared_tables(a.candidate)["results"], model_definitions(a.candidate))
    if a.candidate and not local_server(cfg.model_publisher()):
        raise SystemExit(
            f"--candidate dry-runs a publish of the directory by its path, which only a server on "
            f"this machine can read; {cfg.model_publisher()} is not one. Fix: on a hosted server, "
            f"publish the candidate as its own package (or a version not made latest), wait for its "
            f"build, and replay it with --package or --target-version; or dry-run against a local "
            f"Publisher serving the same model")
    if a.candidate:
        tables, errors, old_forms = dry_run_tables(
            cfg.model_publisher(), cfg.get("model", "environment"),
            f"{cfg.get('model', 'package')}-sim", a.candidate.resolve())
        stored_view_answers(tables, rows, rewritten_text(a.rewritten_workload))
    elif a.tables:
        tables = hand_tables(json.loads(a.tables.read_text()))
        answers = [t for t in tables if t.get("kind") == "answer"]
        if bad := one_row_results([f"{t.get('form')}:{str(t.get('name') or '').split(' ')[-1]}" for t in answers],
                                  obj["model_definitions"]):
            raise SystemExit(f"Invalid --tables {a.tables}: {bad}")
        for t in answers:
            if t.get("rows") == 1:
                print(f"note: {costmodel.short_name(table_name(t))} holds one row. When its query aggregates with no group_by, Publisher never "
                      f"reads its table: {ONE_ROW_FIX}. Its kind here is then `materialized`", file=sys.stderr)
    else:
        tables = proposed_tables(rows, obj)
    if a.extracts and (a.candidate or a.tables):
        obj["extract_skips"] = ["--extracts proposes extracts from the replay's live queries only, so "
                                "with --candidate or --tables it proposes none"]
    if a.extracts:
        made = sorted(t["source"] for t in tables if t.get("kind") == extracts.KIND)
        print(f"extracts proposed: {', '.join(made) if made else 'none'}", file=sys.stderr)
        for w in obj.get("extract_skips") or []:
            print(f"  extract not proposed: {w}", file=sys.stderr)
    if a.served:
        served_rows = read_replay(runs / a.served)
        meta = json.loads((runs / a.served / "run.json").read_text())
        if not simulated_replay(served_rows, meta):
            raise SystemExit(
                f"Invalid --served {a.served}: expected a replay on a server that simulates "
                f"materialization, and its run says mode {meta.get('materializationMode')!r}. "
                f"Fix: start Publisher with --watch-env <env> --materialize-simulate over the "
                f"edited package, replay the workload, and pass that replay")
        for name in served_coverage(tables, served_rows):
            print(f"  ! {name}: another candidate of the same kind on the same source, so its "
                  f"coverage stays the grain rule's (predicted)", file=sys.stderr)
        # read_replay leaves errors out; a refusal is an error, so read them all.
        refused = served_refusals(tables, config.read_jsonl(runs / a.served / "results.jsonl"))
        for x in refused:
            why = " ".join(w for w in (x["reason"], x["reason_class"]) if w) or "see the replay"
            print(f"  ! REFUSED under simulation: {x['qid']} (HTTP {x['status']} {why}"
                  f"{', source ' + x['source'] if x['source'] else ''}). A built table is "
                  f"refused the same way: fix it before building"
                  + (" (INHERITED_FILTER_UNVERIFIED with unresolved_declaration: import the "
                     "file that declares the inherited where: in the target model path. In a package with an "
                     "access gate, a person writes that: take out only a table this edit added)"
                     if x["reason"] == "INHERITED_FILTER_UNVERIFIED"
                     and x["reason_class"] in (None, "unresolved_declaration") else ""),
                  file=sys.stderr)
        obj["served_refusals"] = refused
    # A source whose table the router passed over for a string comparison it
    # cannot prove serves no table under that filter, whatever the grain:
    # beside the grain rule, never instead of it. Read from every replay
    # this run was given.
    gate_rows = rows + (served_rows if a.served else [])
    for m in a.blocked_by:
        gate_rows += read_replay(runs / m)
    blocked = rules.string_gate_blocks(gate_rows)
    tables = block_tables(tables, blocked)
    predicted_refusals(tables, obj)
    if a.candidate and obj["gated_package"] and (left_out := [
            f"{table_name(t)}: {p['why']}" for t in tables for p in t.get("predicted_refusals") or []
            if p["code"] == "inherited_filter_unverified" and not p["stays"]]):
        raise SystemExit(f"Invalid --candidate {a.candidate}: " + costmodel.without_paths("\n  ".join(["", *left_out]),
                                                                                         costmodel.path_names(tables)))
    for t in tables:
        if obj.get("refused_fields"):
            t.setdefault("refused_fields", obj["refused_fields"])
    # Every replay of built tables is a measurement the next forecast should
    # use, newest first: the loop learns from each build without anyone
    # listing them. --measured names them instead.
    replays = a.measured or replays_newest_first(runs, cfg.get("model", "package"))
    for m in replays:
        for qid, got in costmodel.measured_reads(read_replay(runs / m), m).items():
            obj.setdefault("measured", {}).setdefault(qid, []).append(got)
    if replays:
        print(f"measured reads from: {', '.join(replays)}", file=sys.stderr)
    # Which queries a replay ran live because a stored table may not compare
    # their strings as the warehouse does (the path report's collation
    # declines), and which a built table answered: from every replay given.
    given = {a.from_run: rows, **({a.served: served_rows} if a.served else {}),
             **{m: read_replay(runs / m) for m in [*a.blocked_by, *replays]}}
    obj["stored_reads"] = rules.stored_read_evidence(given)
    dry = None
    if a.dry_run_bytes:
        dry = dry_run_bytes.annotate(cfg.model_publisher(), cfg.get("model", "environment"),
                                     cfg.get("model", "package"), rows, tables, a.bq_project)
        if dry.get("skipped"):
            print(f"note: no dry run: {dry['skipped']}", file=sys.stderr)
    if a.count_rows:
        for e in count_rows(cfg, rows, tables, sims / "row-counts.json", obj):
            print(f"  ! could not count {e}", file=sys.stderr)
    found = [] if a.candidate or a.tables else lookups.propose(
        [r for r in rows if rules.kind(r) == rules.LIVE], obj)
    if found and a.count_rows:
        check_lookup_keys(cfg, rows, found, sims / "row-counts.json", obj)
    # A dry run or a hand-written table is past this question.
    shared = [] if a.candidate or a.tables else shared_keys.find(
        rows, obj["extract_model"], source_distinct_needs(pathlib.Path(repo) if repo else None),
        obj.get("slow_query_ms") or SLOW_QUERY_MS)
    if shared and a.count_rows:
        count_shared_keys(cfg, rows, shared, sims / "row-counts.json", obj)
    behind_gate = [] if a.candidate or a.tables else access_gates.blocked(
        rows, obj["gate_refusals"], [f for f, on in zip(("stored", "extract"), proposes(obj)) if on],
        obj.get("slow_query_ms") or SLOW_QUERY_MS)
    tables, narrow = narrow_copies(tables, rows, obj)
    tables, row_grain = row_grain_rollups(tables)
    # After row_grain_rollups: a lookup's rollup holds one row per key by design.
    tables += [t for t in found if t["lookup"].get("most") == 1 and not t["lookup"]["blocked"] and proposes(obj)[0]]
    if found and not proposes(obj)[0]:
        print("note: [performance] serving keeps every table out of the warehouse, so a lookup rollup is described "
              "and is no option. Fix: serving = \"warehouse\" or \"either\"", file=sys.stderr)
    # Exact stored results, after the counts: a copy that serves a slow query
    # fast (by its rows) leaves no stored result to propose for it.
    added: list[dict[str, Any]] = []
    if not (a.candidate or a.tables):
        added = (answer_tables(rows, obj) if a.answers
                 else stored_results(rows, tables, obj, ad_hoc=a.rewrite_callers))
    elif a.answers:
        added = answer_tables(rows, obj)
    # A stored result is refused like a rollup when its source inherits a
    # where: the target model cannot resolve; it is added after the first pass.
    predicted_refusals(added, obj)
    tables += added
    uncounted = sorted({t["source"] for t in tables if t["kind"] == "materialized" and t.get("rows") is None})
    if uncounted and not a.candidate:
        print(f"note: the rows of {', '.join(uncounted)} are not known, so a stored copy of each is shown "
              f"with no gain and never chosen. Fix: simulate --count-rows (one count() a source)",
              file=sys.stderr)
    tier = "dry-run" if a.candidate else "hand" if a.tables else "estimate"
    opts, preds = options(rows, tables, obj, bool(a.candidate))
    label = sim_label(a.from_run, bool(a.candidate), a.label or "", bool(a.tables))
    sim_stuck = [{"qid": r["qid"], "why": "; ".join(r["unmergeable"]),
                  "weighted_ms": r["median_ms"] * (r.get("count") or 1)}
                 for r in rows if r.get("unmergeable") and not r.get("lookup")]
    sim = {"label": label, "from": a.from_run, "candidate": str(a.candidate) if a.candidate else None,
           "served": a.served,
           "unmergeable": sim_stuck,
           "weighted_ms": sum(r["median_ms"] * (r.get("count") or 1) for r in rows),
           # The replay's time split by the surface that asked each query,
           # when its workload named one (rules.by_surface).
           "weighted_ms_by_surface": rules.by_surface(rows),
           "tier": tier, "objective": obj, "assumptions": assumptions(obj, tier),
           "calibrated": calibration(obj) is None,
           "packageErrors": errors, "oldFormWarnings": old_forms, "legacyAnnotations": legacy,
           "options": opts, "predictions": preds,
           # What the log the workload came from says beside the replay (cost_report.log_lines).
           "log_cost": cost_report.log_lines(rows),
           # What the replay it reads cost to run (cost_report.not_counted).
           "replay_bytes": cost_report.replay_bytes(config.read_jsonl(runs / a.from_run / "results.jsonl")),
           # When no option that builds a table meets every limit: the nearest one's name (cost_report.closest).
           "closest_to_limits": (cost_report.closest(opts, obj) or {}).get("option"),
           # The fastest search's Pareto front: the sets it scored that no
           # other beats on the objective, the table count and the build time
           # a day all at once (choose).
           "pareto": next((o["pareto"] for o in opts if o.get("pareto") is not None), None),
           # The rollup candidates kept after dominance, the cap and the row
           # counts, each with where its grain came from and what it covers;
           # and the ones the per-source cap cut (prune_lattice).
           "lattice": [{"source": t["source"], "grain": t["grain"], "origin": t.get("lattice"),
                        "covers": t.get("covers"), "rows": t.get("rows")}
                       for t in tables if t.get("kind") == "rollup" and t.get("lattice")],
           "lattice_cut": obj.get("lattice_cut") or {},
           # Slow live queries no stored result is proposed for, and why.
           "result_skips": obj.get("result_skips"),
           "gate_blocked": blocked,
           "collation": collation_summary(preds),
           # Why a source or a query was left out of the extracts (none when
           # serving proposes no extract).
           "extract_skips": obj.get("extract_skips"),
           "gate_skips": obj.get("gate_skips") or [],
           # What BigQuery's dry runs said, or why none ran (--dry-run-bytes).
           "dry_run_bytes": dry,
           "predicted_refusals": [p_ for t in tables for p_ in t.get("predicted_refusals") or []],
           # Proposed rollups at about their source's row grain, left out.
           "row_grain_rollups": row_grain,
           # Rollups kept with rows unknown: their grain could not be counted.
           "uncounted_rollups": uncounted_rollups(tables),
           # Full copies left out: their queries read a small part of them.
           "narrow_copies": narrow,
           # Measures that read one stored row for the full key, and what to write for them (lookups.py).
           "lookups": found,
           # Keys several slow queries on one source share: evidence for a new source, never an option (shared_keys.py).
           "shared_keys": shared,
           # Sources slow queries read that an access gate allows no table over, and the fields it reads (access_gates.py).
           "blocked_sources": behind_gate,
           # The one that covers more of the slow runs than `fastest` speeds up, in words: R options and R end say it.
           "beyond_fastest": beyond_fastest(opts, preds, shared, obj.get("slow_query_ms") or SLOW_QUERY_MS,
                                            obj.get("latency_band") or 0.0, behind_gate),
           # Stored copies whose build bytes are a guess: [performance]
           # source_bytes does not size their source.
           "dry_run": dry_run_outcome(tables) if a.candidate else None,
           # The load error's lines, when the candidate would not load.
           "load_failure": next(({k: t[k] for k in ("load_codes", "load_lines", "verdict_message")}
                                 for t in tables if t.get("verdict") == "load_fails"), None),
           # Extracts a loaded dry run sent no plan for (dry_run_tables).
           "dry_run_unreported": sorted(t["source"] for t in tables if t.get("unreported")),
           "unsized_sources": sorted({t["source"] for t in tables if t.get("kind") == "materialized"
                                      and t.get("build_bytes") is None
                                      and (obj.get("source_bytes") or {}).get(t["source"]) is None}),
           "declared": {"materialized": obj.get("declared", {}).get("materialized") or {},
                        "rollups": sorted(list(r) for r in obj.get("declared", {}).get("rollups") or []),
                        "extracts": sorted(obj.get("declared", {}).get("extracts") or [])}}
    write(sims / label, sim)
    print(report(sim))
    if a.package:
        print(f"\noptions app: {write_package(sims / label, sim)}")
    for e in errors:
        print(f"  ! the candidate package reports: {e}")
    if a.candidate and never_read:
        print(f"  ! never read, though the dry run says it would serve: {never_read}")
    print(f"\n{sims / label / 'options.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
