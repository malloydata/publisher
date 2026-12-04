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

**The goal** (`objective = "latency"`, the default) is lower latency for each
query a person runs: the share of runs over `slow_query_ms` (one second),
then the p95, then the p50, with every answer unchanged. Building tables is a
limit, not a cost weighed against the time saved: tables refresh every
`max_staleness_hours` (daily by default) and a day's builds must fit
`max_build_ms_per_day` (one hour by default). A workload's counts say which
queries matter most; they never decide whether a table is worth building,
because a demo's queries run once where a customer's run a thousand times.

**Options from the replay** (no `--candidate`). For each source, it proposes a
stored copy of the source (`#(materialize)`: the same source, read from
storage) and `#(rollup)` grains: the grain of each query still answered live,
and the union of them. A rollup at grain G holding measures M answers a query on the same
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
every limit; cost (`max_usd_per_day`) is a limit, and breaks ties.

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

**A check** (`--check <sim-label> --against <replay>`): step 7. It is the
design's `compare` in miniature: a prediction against the measured build. Each predicted
query is compared with what the replay measured: which table answered it, and
its time. The gaps are what to correct: `table_read_ms`, the build estimate,
or the coverage rule.

Writes `<workdir>/simulations/<label>/`: `options.json` (the options, every
prediction and the assumptions), `options.csv` and `predictions.csv` (for the
options app), and prints the options against the objective.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # the agent computer mounts this package read-only

import argparse
import csv
import json
import math
import pathlib
import shutil
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import costmodel  # noqa: E402
import rules  # noqa: E402
import ledger  # noqa: E402

OBJECTIVES = ("latency", "weighted_ms", "p95_ms")
MAX_GRAIN = 6
OPTION_COLUMNS = ["option", "kind", "source", "grain", "measures", "tier", "covered",
                  "objective_before", "objective_after",
                  "p50_before_ms", "p50_after_ms", "p95_before_ms", "p95_after_ms",
                  "slow_share_before", "slow_share_after", "slow_query_ms", "faster_queries",
                  "saved_ms_per_day", "build_ms",
                  "refreshes_per_day", "build_ms_per_day", "max_build_ms_per_day",
                  "stored_bytes", "staleness_hours",
                  "usd_per_day", "warehouse_usd_per_day", "credible_usd_per_day",
                  "warehouse_ms_per_day", "warehouse_bytes_per_day", "build_bytes",
                  "build_usd_per_day", "storage_usd_per_day", "feasible", "why_not",
                  "how_found",
                  # The design's tradeoff table (materialization-dev-experience-design.md,
                  # step 3), each number with how it is known.
                  "queries_served", "runs_served", "coverage_basis", "rows", "rows_basis",
                  "stored_bytes", "size_basis", "build_basis", "build_bytes_high",
                  "objective_basis", "objective_low", "objective_high", "freshness_basis",
                  "changes_shape", "basis"]
PREDICTION_COLUMNS = ["option", "qid", "source", "count", "bytes", "before_ms", "predicted_ms",
                      "covered", "table", "why_not"]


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
    rows = [r for r in ledger.read_jsonl(path) if not r.get("error") and r.get("median_ms") is not None]
    unknown = [r["qid"] for r in rows if rules.kind(r) is None]
    if unknown:
        print(f"  ! {len(unknown)} of {len(rows)} queries in {run.name} do not say what answered "
              f"them ({', '.join(unknown[:5])}); left out. Fix: replay on a server that reports "
              f"a path (0.13 or later)", file=sys.stderr)
    return [r for r in rows if rules.kind(r) is not None]


def replays_newest_first(runs: pathlib.Path, package: str | None = None) -> list[str]:
    """Every query replay in the workdir that a table answered a query in,
    newest first; with `package`, only replays of that package (a workdir
    shared by several targets holds others' replays, whose read speeds are
    not this target's)."""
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
        if any(rules.kind(r) not in (rules.LIVE, None) for r in ledger.read_jsonl(res)):
            out.append((m.get("started") or "", d.name))
    return [n for _, n in sorted(out, reverse=True)]


def sim_label(from_run: str) -> str:
    """The default simulation label, and so its folder's name: `sim-` and the
    replay's own name, never the path it was given by (an absolute --from
    made the folder a path under simulations/)."""
    return f"sim-{pathlib.Path(str(from_run).rstrip('/')).name}"


def objective(cfg: Any) -> dict[str, Any]:
    """The speed objective from [performance], with every default said."""
    get = lambda k: cfg.get("performance", k)  # noqa: E731
    obj = get("objective")
    if obj not in OBJECTIVES:
        raise SystemExit(f"Invalid eval.toml on 'performance.objective': expected one of "
                         f"{', '.join(OBJECTIVES)}, got {obj!r}. Fix: objective = \"latency\"")
    return {"objective": obj,
            "max_staleness_hours": get("max_staleness_hours"),
            "max_build_ms_per_day": get("max_build_ms_per_day"),
            "max_usd_per_day": get("max_usd_per_day"),
            "usd_per_compute_hour": get("usd_per_compute_hour"),
            "usd_per_tb_scanned": get("usd_per_tb_scanned"),
            "usd_per_tib_scanned": get("usd_per_tib_scanned"),
            "credible_usd_per_compute_hour": get("credible_usd_per_compute_hour"),
            "credible_usd_per_gb_month": get("credible_usd_per_gb_month"),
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
            "credible_free_compute_hours_per_month": get("credible_free_compute_hours_per_month"),
            "credible_free_storage_gb": get("credible_free_storage_gb"),
            "small_table_rows": get("small_table_rows"),
            "allow_model_changes": get("allow_model_changes") is True,
            # On unless set false: Publisher stores a distinct count whose
            # field is in the grain (#2140), and without it a workload of
            # distinct counts has no rollup that covers it.
            "rollup_distinct_counts": get("rollup_distinct_counts") is not False,
            "table_read_ms": get("table_read_ms"),
            "slow_query_ms": get("slow_query_ms"),
            "latency_band": get("latency_band"),
            "stored_scan_rows_per_second": get("stored_scan_rows_per_second"),
            "stored_distinct_rows_per_second": get("stored_distinct_rows_per_second"),
            "table_storage": config.table_storage(cfg),
            "max_query_ms": get("max_query_ms")}


# ------------------------------------------------------------------ measures

import re  # noqa: E402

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
NOT_MERGEABLE = (
    (re.compile(r"\bcount\s*\(\s*[^)\s]"), "a distinct count (count(x))"),
    (re.compile(r"\.avg\s*\(|\bavg\s*\("), "an average"),
    (re.compile(r"\b(percentile|median|stddev|variance|string_agg|count_distinct|"
                r"approx_\w+)\s*\(", re.I), "an aggregate that cannot be added up"),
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
TAGGED_SOURCE = re.compile(r"((?:^[ \t]*#[^\n]*\n)+)[ \t]*source:\s*(\w+)\s+is\b", re.M)
ROLLUP_TAG = re.compile(r"#\(rollup\)[^\n]*?grain\s*=\s*\[([^\]]*)\]")


def declared_tables(repo: pathlib.Path | None) -> dict[str, Any]:
    """The tables the model already declares, read from its tags:
    `materialized` (source -> its `storage=` destination, or "" for the
    source's own warehouse) for `#(materialize)` and `#@ persist`, and
    `rollups`, each (source, sorted grain) of a `#(rollup)`. Locally nothing
    is built, so a replay never shows these served; they are not proposed
    again, and their effect is measured only on a host."""
    out: dict[str, Any] = {"materialized": {}, "rollups": []}
    if not repo or not repo.is_dir():
        return out
    for f in config.malloy_files(repo):
        text = re.sub(r"//[^\n]*", "", f.read_text())
        for m in TAGGED_SOURCE.finditer(text):
            tags = m.group(1)
            if re.search(r"#\(materialize\b|#@\s*persist\b", tags):
                st = re.search(r"""storage\s*=\s*["']?([\w.-]+)""", tags)
                out["materialized"][m.group(2)] = st.group(1) if st else ""
        sources = [(m.start(), m.group(1)) for m in SOURCE_DEF.finditer(text)]
        for m in ROLLUP_TAG.finditer(text):
            src = next((n for at, n in reversed(sources) if at < m.start()), None)
            grain = sorted(g.strip().strip("'\"") for g in m.group(1).split(",") if g.strip())
            if src and (src, tuple(grain)) not in out["rollups"]:
                out["rollups"].append((src, tuple(grain)))
    return out


def model_extends(repo: pathlib.Path | None) -> dict[str, str]:
    """Each source the package declares on another source (`source: s is
    p extend {...}`), and that parent. Read from the .malloy files."""
    if not repo or not repo.is_dir():
        return {}
    text = "\n".join(re.sub(r"//[^\n]*", "", f.read_text()) for f in config.malloy_files(repo))
    return {m.group(1): m.group(2) for m in SOURCE_DEF.finditer(text)
            if m.group(2) and m.group(2) != m.group(1) and not text[m.end():m.end() + 1] == "."}


def predicted_refusals(tables: list[dict[str, Any]], obj: dict[str, Any]) -> None:
    """The refusals the model's text already shows, marked on each table as
    `predicted_refusals` (code and why), before any dry run:

    - upstream_table_unusable: a stored copy of an extension of a `storage=`
      source cannot be built over its parent's table, so it is refused (the
      table is marked refused and serves nothing);
    - cross_connection_join: a query that joins from a stored source to one
      that is not stored runs live; the table still serves its other
      queries."""
    declared = (obj.get("declared") or {}).get("materialized") or {}
    extends, joins = obj.get("extends") or {}, obj.get("joins") or {}
    stored = set(declared) | {t["source"] for t in tables if t.get("kind") == "materialized"}
    for t in tables:
        if t.get("kind") != "materialized":
            continue
        notes = []
        parent = extends.get(t["source"])
        if parent and declared.get(parent):
            notes.append(("upstream_table_unusable",
                          f"{t['source']} extends {parent}, a storage= source, and a build over its "
                          f"parent's table is refused"))
            t["verdict"], t["verdict_message"] = "refused", f"predicted refusal (upstream_table_unusable): {notes[-1][1]}"
        live_joins = sorted(j for j in joins.get(t["source"], set()) if j not in stored)
        if live_joins:
            notes.append(("cross_connection_join",
                          f"a query on {t['source']} that joins {', '.join(live_joins)} runs live while "
                          f"{'it is' if len(live_joins) == 1 else 'they are'} not stored"))
        if notes:
            t["predicted_refusals"] = [{"code": c, "why": w} for c, w in notes]


def model_joins(repo: pathlib.Path | None) -> dict[str, set[str]]:
    """Each source the package declares, and the sources it joins, its own
    and those of the source it extends. Read from the .malloy files, so it is
    an estimate; the dry run is the router's own word."""
    if not repo or not repo.is_dir():
        return {}
    text = "\n".join(f.read_text() for f in config.malloy_files(repo))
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
    text = "\n".join(f.read_text() for f in config.malloy_files(repo))
    starts = [(m.start(), m.group(1), m.group(2)) for m in SOURCE_DEF.finditer(text)]
    own: dict[str, dict[str, str]] = {}
    base: dict[str, str | None] = {}
    for i, (at, name, parent) in enumerate(starts):
        end = starts[i + 1][0] if i + 1 < len(starts) else len(text)
        own[name] = {a: (src or a) for a, src in JOIN_ALIAS.findall(text[at:end])}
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


def stored_join_conflicts(tables: list[dict[str, Any]], obj: dict[str, Any]) -> list[str]:
    """Rollups this option cannot build: a rollup whose source joins a source
    the same option stores in a storage destination. Publisher refuses it
    (`rollup-not-built`): its base would read a stored upstream it never
    rebuilds from raw."""
    if obj.get("table_storage") not in ("credible", "either"):
        return []
    joins = obj.get("joins") or {}
    stored = {t["source"] for t in tables if t["kind"] == "materialized"}
    out = []
    for t in tables:
        if t["kind"] != "rollup":
            continue
        hit = sorted(joins.get(t["source"], set()) & stored)
        if hit:
            out.append(f"a rollup on {t['source']} is not built while {', '.join(hit)} "
                       f"(which {t['source']} joins) is stored in a storage destination")
    return sorted(set(out))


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


def covers(table: dict[str, Any], row: dict[str, Any]) -> tuple[bool, str | None]:
    """Would `table` answer this query? (yes, why not). The router's rule for a
    rollup: same source, grain holds every grouped and filtered field, every
    measure is stored, and every measure can be added up (`NOT_MERGEABLE`
    otherwise, read from the model by measure_kinds). A materialized source
    answers any query on it."""
    if table.get("answers") is not None:
        # A table a model change adds answers the queries the change rewrote
        # to read it, which the person names: the grain rule cannot see them.
        return (row.get("qid") in table["answers"],
                None if row.get("qid") in table["answers"] else "not among the queries it answers")
    shape = row.get("shape")
    if table["kind"] == "rollup" and row.get("unmergeable"):
        return False, "NOT_MERGEABLE: " + "; ".join(row["unmergeable"])
    lacking = sorted(set(row.get("needs_grain") or []) - set(table.get("grain") or []))
    if table["kind"] == "rollup" and lacking:
        return False, (f"DISTINCT_NOT_IN_GRAIN: a distinct count needs {', '.join(lacking)} "
                       f"in the grain")
    if not shape:
        return False, "no path report for this query, so its shape is unknown"
    if shape.get("sourceName") != table["source"]:
        return False, "another source"
    if table["kind"] == "materialized":
        return True, None
    # A joined field returned under its own path carries its annotations
    # (docs, formats), which a rollup's stored columns cannot; Publisher
    # serves it from the rollup only under a name of the query's own
    # (`group_by: name is species.common_name`).
    text = row.get("query") or ""
    bare = sorted(f for f in shape.get("groupedBy") or [] if "." in f
                  and not re.search(r"\w\s+is\s+" + re.escape(f) + r"\b", text))
    if bare:
        return False, (f"JOINED_FIELD: the query returns {', '.join(bare)} under its own path, "
                       f"which a rollup serves only renamed (`group_by: name is {bare[0]}`)")
    # A field the router refused on a built rollup of this source (a check
    # learned it: the stored type cannot hold the live one).
    refused = sorted(dims(shape) & set((table.get("refused_fields") or {}).get(table["source"], [])))
    if refused:
        return False, f"REFUSED_FIELD: the router refused {', '.join(refused)} on a built rollup"
    missing = sorted(dims(shape) - set(table["grain"]))
    if missing:
        return False, f"GRAIN_TOO_COARSE: the grain lacks {', '.join(missing)}"
    absent = sorted(set(shape.get("measures") or []) - set(table["measures"]))
    if absent:
        return False, f"MISSING_FIELD: the table does not store {', '.join(absent)}"
    return True, None


def proposed_tables(rows: list[dict[str, Any]],
                    obj: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Tables worth trying, from the queries still answered live: per source,
    a rollup at each query's own grain and at the union of them while it stays
    small, each holding the measures of the queries its grain covers; and a
    stored copy of the source. With `obj` (the model's joins), also a stored
    copy of each source a live query reads only through a join: a stored
    source answers such a query only when the joined source is stored too."""
    live = [r for r in rows if rules.kind(r) == rules.LIVE
            and r.get("shape")]
    by_source: dict[str, list[dict[str, Any]]] = {}
    for r in live:
        by_source.setdefault(r["shape"]["sourceName"], []).append(r)
    out, seen = [], set()
    for src, rs in sorted(by_source.items()):
        # A query with a distinct count needs the counted field in the grain.
        grains = [sorted(dims(r["shape"]) | set(r.get("needs_grain") or [])) for r in rs]
        union = sorted(set().union(*map(set, grains)))
        if len(union) <= MAX_GRAIN:
            grains.append(union)
        declared = (obj or {}).get("declared") or {}
        for g in grains:
            key = (src, tuple(g))
            if key in seen or key in {(s_, tuple(g_)) for s_, g_ in declared.get("rollups") or []}:
                continue
            seen.add(key)
            measures = sorted({m for r in rs if dims(r["shape"]) | set(r.get("needs_grain") or []) <= set(g)
                               and not r.get("unmergeable")
                               for m in r["shape"].get("measures") or []
                               if rollup_measure(m, g, obj or {}, src)})
            if measures:
                out.append({"kind": "rollup", "source": src, "grain": g, "measures": measures,
                            "tier": "estimate"})
        # A stored copy answers any query on its source, distinct counts
        # included. Its read time is not forecast before it is measured
        # (costmodel.read_forecast), so it wins only on a measured replay.
        if src not in (declared.get("materialized") or {}):
            out.append({"kind": "materialized", "source": src, "name": f"copy of {src}",
                        "grain": [], "measures": [], "tier": "estimate"})
    declared = (obj or {}).get("declared") or {}
    for src in sorted({s for r in live for s in joined_sources(r, obj or {})} - set(by_source)
                      - set(declared.get("materialized") or {})):
        out.append({"kind": "materialized", "source": src, "name": f"copy of {src}",
                    "grain": [], "measures": [], "tier": "estimate"})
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


def answer_tables(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One stored answer per query still answered live: the query's own
    result kept as a table (a source built from the query, which the query is
    rewritten to read). It answers that one query exactly, distinct counts
    included, from as many rows as the answer has. A model change, so it is
    proposed only on request (--answers): every query fast, at the cost of a
    table per question and a model that names each one."""
    out = []
    for r in rows:
        if rules.kind(r) not in (rules.LIVE, None) or r.get("n_rows") is None:
            continue
        out.append({"kind": "answer", "source": f"answer:{r['qid']}", "name": f"answer:{r['qid']}",
                    "grain": [], "measures": [], "answers": [r["qid"]], "rows": r["n_rows"],
                    "build_bytes": r.get("query_cost_bytes"), "build_ms": r["median_ms"],
                    "tier": "model change", "model_change": True})
    return out


def local_server(base: str) -> bool:
    """Whether the Publisher at `base` runs on this machine, so it can read a
    directory here by its path."""
    host = urllib.parse.urlparse(base).hostname or ""
    return host in ("localhost", "127.0.0.1", "::1") or host.endswith(".localhost")


SIM_VERSION = "0.0.0-simulate"


def with_version(location: pathlib.Path) -> pathlib.Path:
    """The directory to dry-run publish. Publisher refuses a package whose
    publisher.json has no `version`, and a Credible draft has none (the platform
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


def dry_run_tables(base: str, environment: str, name: str,
                   location: pathlib.Path) -> tuple[list[dict[str, Any]], list[str]]:
    """The tables an edited package would build, from a dry-run publish: each
    with its grain, measures and serve verdict. Nothing is built. Returns
    (tables, the package's error warnings)."""
    location = with_version(location)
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
        if reason == NOT_CHECKABLE_REASON:
            # Over a proxy to a host, every storage= table is refused this
            # way: the dry run says nothing about whether it would serve on
            # the host, so the table stays a candidate, forecast by the
            # grain rule, and is marked not checkable here.
            tables.append({"name": name, "kind": "materialized", "source": str(name).split("@")[0],
                           "grain": [], "measures": [], "tier": "dry-run", "verdict": "not_checkable",
                           "verdict_message": f"not checkable here ({reason}): {said}"})
            continue
        tables.append({"name": name, "kind": "refused", "source": str(name).split("@")[0],
                       "grain": [], "measures": [], "tier": "dry-run", "verdict": "refused",
                       "verdict_message": f"{str(name).split('@')[0]} is refused"
                                          + (f" ({reason})" if reason else "") + f": {said}"})
    apply_summary(tables, d.get("materializationSummary"))
    errors = [w.get("message") for w in d.get("warnings") or [] if w.get("severity") == "error"]
    return tables, errors


NUMBER = re.compile(r"-?\d[\d,]*(?:\.\d+)?(?:[eE][+-]?\d+)?")


def fact_number(v: Any) -> float | None:
    """The first number in a fact's value (`"12,345"`, `"about 1.2e6 bytes"`)."""
    m = NUMBER.search(str(v)) if v is not None else None
    return float(m.group(0).replace(",", "")) if m else None


# A dry run over a proxy to a host refuses every storage= table this way. It
# is not "no table would serve": the check could not run here.
NOT_CHECKABLE_REASON = "storage_source_unsupported"


def dry_run_outcome(tables: list[dict[str, Any]]) -> str:
    """What a candidate's dry run said, for `R predict --dry-run`: `serves`
    when a table would serve, `not_checkable` when every table it named
    could not be checked here, else `no_table_serves`."""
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
        t = next((x for x in tables if x.get("name") in names and x.get("kind") != "refused"), None)
        if t is None:
            continue
        t["state"] = it.get("state")
        if it.get("reason") == NOT_CHECKABLE_REASON:
            t["verdict"] = "not_checkable"
            t["verdict_message"] = f"not checkable here ({NOT_CHECKABLE_REASON}): {it.get('message') or ''}".rstrip(": ")
            continue
        if it.get("state") in ("refused", "not_buildable") or it.get("serves") == "live":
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


def served_coverage(tables: list[dict[str, Any]], served: list[dict[str, Any]]) -> list[str]:
    """Which queries each table answers, read off a replay of the candidate
    under simulated materialization: the path report's table, matched to a
    candidate by kind and source. A table so matched answers exactly those
    queries (`coverage_basis: exact`). Two candidates of one kind on one
    source cannot be told apart this way, so they keep the grain rule; the
    names of those are returned."""
    hits: dict[tuple[str, str], list[str]] = {}
    for r in served:
        sb = r.get("served_by") or {}
        if sb.get("kind") in ("live", None):
            continue
        src = (r.get("shape") or {}).get("sourceName") or r.get("source")
        # A persisted view or named query is a stored table to the plan.
        kind = "materialized" if sb["kind"] in ("view", "query") else sb["kind"]
        hits.setdefault((kind, str(src)), []).append(r["qid"])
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


def simulated_replay(rows: list[dict[str, Any]], meta: dict[str, Any]) -> bool:
    """Whether a replay ran on a server simulating materialization."""
    return meta.get("materializationMode") == "simulated" or any(
        (r.get("served_by") or {}).get("mode") == "simulated" for r in rows)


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
    if t.get("rows") is not None:
        return t["rows"] * 8 * max(1, len(t.get("grain") or []) + len(t.get("measures") or []))
    return None


def score(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
          obj: dict[str, Any], label: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """One option: these tables added. Its predicted time and cost, and per
    query the predicted time with its band and how it was forecast."""
    cache_ms = obj.get("cache_ms") or 250.0
    serving = [t for t in tables if t.get("verdict") not in ("live", "refused")]
    stored = {t["source"] for t in serving if t["kind"] == "materialized"}
    on_credible = obj.get("table_storage") in ("credible", "either")
    preds: list[dict[str, Any]] = []
    before, after, low, high = [], [], [], []
    saved = credible_read_ms = 0.0
    live: list[dict[str, Any]] = []
    for r in rows:
        count = r.get("count") or 1
        hit, why = None, None
        for t in serving:
            ok, w = covers(t, r)
            if ok and t["kind"] == "materialized":
                # A stored source answers a query only when every source the
                # query reads through a join is stored with it; else Publisher
                # answers that query live.
                apart = sorted(joined_sources(r, obj) - stored)
                if apart:
                    ok, w = False, (f"JOIN_NOT_STORED: the query reads {', '.join(apart)} through a "
                                    f"join, and this option does not store {'it' if len(apart) == 1 else 'them'}")
            if ok:
                hit = t
                break
            why = why or (w if w != "another source" else None)
        if not serving and tables:
            why = "; ".join(f"{t.get('name')}: {t.get('verdict_message') or t.get('verdict')}"
                            for t in tables)
        already = rules.kind(r) not in (rules.LIVE, None)
        ms = r["median_ms"]
        cache = 0.0 if already else costmodel.cache_rate(r, obj)
        # A run the warehouse's result cache answers is free and quick; a
        # table has no such cache.
        was = (1 - cache) * ms + cache * min(cache_ms, ms)
        if hit and not already:
            f = costmodel.read_forecast(hit, {**r, "today_ms": was}, obj)
            new, lo, hi, method = f["ms"], f["low"], f["high"], f["method"]
        else:
            new = lo = hi = was
            method = "measured: already answered by a table" if already else "measured live"
        saved += (was - new) * count
        if hit or already:
            if on_credible:
                credible_read_ms += new * count
            else:
                live.append({"count": count, "ms": new, "bytes": 0, "cache": 0.0})
        else:
            live.append({"count": count, "ms": ms, "bytes": r.get("query_cost_bytes"),
                         "cache": cache})
        before.append((was, count))
        after.append((new, count))
        low.append((lo, count))
        high.append((hi, count))
        preds.append({"option": label, "qid": r["qid"], "source": r.get("source"), "count": count,
                      "bytes": 0 if (hit or already) else r.get("query_cost_bytes"),
                      "cache_hit_rate": cache, "before_ms": round(was, 1),
                      "predicted_ms": round(new, 1), "low_ms": round(lo, 1), "high_ms": round(hi, 1),
                      "method": method, "covered": bool(hit or already),
                      "answered_by": (hit["kind"] if hit and not already else rules.kind(r)),
                      "table": (table_name(hit) if hit and not already
                                else (r.get("served_by") or {}).get("tableId")),
                      "why_not": None if hit or already else why})

    def objective_value(xs: list[tuple[float, int]]) -> float | None:
        # `latency` ranks on several numbers (latency_key); its one stored
        # number is the p95.
        if obj["objective"] in ("p95_ms", "latency"):
            return rules.weighted_percentile(xs, 0.95)
        return round(sum(ms * c for ms, c in xs), 1)

    slow = obj.get("slow_query_ms") or SLOW_QUERY_MS
    runs = sum(c for _, c in before) or 1

    def slow_share(xs: list[tuple[float, int]]) -> float:
        return round(sum(c for ms, c in xs if ms > slow) / runs, 4)

    band = obj.get("latency_band") or 0.0

    # One build of each table: about one pass over the base, as the slowest
    # live query on it, scaled by what a check measured (`build_factor`, 1
    # until calibrated). A stored copy reads its whole source
    # (`source_bytes`); a rollup about the most any one query on its source
    # read; a check's measured bytes beat both.
    builds = []
    stored_bytes = 0.0
    for t in serving:
        on = [r for r in rows if (r.get("shape") or {}).get("sourceName") == t["source"]]
        ms = max((r["median_ms"] for r in on), default=0.0) * (obj.get("build_factor") or 1.0)
        # Only the bytes a query reported: a null is "not reported" (a proxy
        # to a host reports none), and then this guess is unknown, not 0.
        most = max((r["query_cost_bytes"] for r in on
                    if isinstance(r.get("query_cost_bytes"), (int, float))), default=None)
        full = (obj.get("source_bytes") or {}).get(t["source"]) if t["kind"] == "materialized" else None
        measured = (obj.get("build_bytes") or {}).get(t.get("name") or t["source"])
        if t.get("build_bytes") is not None:
            measured = t["build_bytes"]
        # A hand-written table (a model change's) says its own build cost: no
        # query on its source exists before the change.
        builds.append({"ms": t["build_ms"] if t.get("build_ms") is not None else ms,
                       "bytes": measured if measured is not None else (full or most),
                       "table": table_name(t), "kind": t["kind"], "source": t["source"],
                       "grain": ",".join(t.get("grain") or [])})
        stored_bytes += table_bytes(t, obj) or 0.0
    build = sum(b["ms"] for b in builds)
    stale = obj["max_staleness_hours"]
    # Builds a day to keep the data within max_staleness_hours: whole builds
    # when the limit is under a day, a fraction (one a week is 1/7) above it.
    per_day = (math.ceil(24 / stale) if stale < 24 else 24 / stale) if stale else 24
    build_day = round(build * per_day, 1)
    wh_usd, wh_how = costmodel.warehouse_usd(obj, live, builds, per_day)
    # Credible writes a table it stores for as long as the build runs, and
    # answers from it; the warehouse runs the build's query either way.
    cr_compute, cr_storage = costmodel.credible_usd(
        obj, credible_read_ms, build_day if on_credible else 0.0,
        stored_bytes if on_credible else 0.0)
    wh_storage = 0.0 if on_credible else stored_bytes / 1e9 * (obj.get("usd_per_gb_month") or 0) / 30
    usd = None if wh_usd is None else round(wh_usd + cr_compute + cr_storage + wh_storage, 4)
    # Bytes a day, None when any query or build it adds up did not report
    # its bytes: a sum missing some would read as the whole. Then
    # `bytes_unreported` counts what was missing.
    known = ([costmodel.billed_bytes(q["bytes"], obj) * q["count"] * (1 - q["cache"])
              for q in live if q["bytes"] is not None]
             + [b["bytes"] * per_day for b in builds if b["bytes"] is not None])
    bytes_unreported = (sum(1 for q in live if q["bytes"] is None)
                        + sum(1 for b in builds if b["bytes"] is None))
    bytes_day = round(sum(known)) if not bytes_unreported else None
    build_only, _ = costmodel.warehouse_usd(obj, [], builds, per_day)
    why_not = []
    if obj["max_build_ms_per_day"] and build_day > obj["max_build_ms_per_day"]:
        why_not.append(f"its builds take {span(build_day)} of warehouse time a day ({span(build)} a refresh, "
                       f"{per_day:g} a day), over the daily build budget of "
                       f"{span(obj['max_build_ms_per_day'])} (max_build_ms_per_day)")
    over_budget = costmodel.within_budget(usd, obj, obj.get("baseline_usd"))
    if over_budget and tables:
        why_not.append(over_budget)
    limit = obj.get("max_query_ms")
    over = [p["qid"] for p in preds if limit and p["predicted_ms"] > limit]
    if over:
        why_not.append(f"{len(over)} quer{'y' if len(over) == 1 else 'ies'} still over "
                       f"max_query_ms: {', '.join(over[:5])}")
    why_not += stored_join_conflicts(serving, obj)
    have = {t.get("name") for t in tables}
    missing = sorted({r for t in tables for r in t.get("requires") or [] if r not in have})
    if missing:
        # A rollup stacked on a stored source cannot be built without it.
        why_not.append(f"needs {', '.join(missing)}, which this option does not build")
    if tables and not serving:
        why_not.append("no table would serve: " + "; ".join(
            f"{t.get('verdict_message') or t.get('verdict')}" for t in tables)[:500])
    option = {
        "option": label,
        "kind": ",".join(sorted({t["kind"] for t in tables})) or "none",
        "source": ",".join(sorted({t["source"] for t in tables})),
        "grain": "; ".join(",".join(t.get("grain") or []) for t in tables if t["kind"] == "rollup"),
        "measures": "; ".join(",".join(t.get("measures") or []) for t in tables if t["kind"] == "rollup"),
        "tier": ",".join(sorted({t.get("tier") or "hand" for t in tables})) or "baseline",
        "tables": tables,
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
        "mean_after_ms": round(sum(ms * c for ms, c in after) / runs, 1),
        # Queries forecast faster by more than the noise band.
        "faster_queries": sum(1 for p in preds if p["predicted_ms"] < p["before_ms"] * (1 - band)),
        "saved_ms_per_day": round(saved, 1),
        # Building is a limit (max_build_ms_per_day), never subtracted from
        # the time saved: one build a day serves every run of every query.
        "build_ms": round(build, 1),
        "refreshes_per_day": per_day,
        "build_ms_per_day": build_day,
        "max_build_ms_per_day": obj["max_build_ms_per_day"],
        # Time a day, serving and building: the solver's tie-break when no
        # price is set, and a fixed-cost database's load.
        "warehouse_ms_per_day": round(sum(ms * c for ms, c in after) + build_day, 1),
        "warehouse_bytes_per_day": bytes_day,
        "build_bytes": (None if any(b["bytes"] is None for b in builds)
                        else round(sum(b["bytes"] for b in builds))),
        "bytes_unreported": bytes_unreported,
        "build_usd_per_day": None if build_only is None else round(
            build_only + (costmodel.credible_usd(obj, 0, build_day, 0)[0] if on_credible else 0), 4),
        "storage_usd_per_day": round(cr_storage + wh_storage, 4) if stored_bytes else None,
        "stored_bytes": round(stored_bytes) if stored_bytes else None,
        "staleness_hours": round(24 / per_day, 2),
        "usd_per_day": usd,
        "warehouse_usd_per_day": None if wh_usd is None else round(wh_usd, 4),
        "credible_usd_per_day": round(cr_compute, 4),
        "cost_method": wh_how,
        "feasible": not why_not,
        "why_not": "; ".join(why_not) or None,
        # What no further table can fix (a budget, a conflict, a missing base);
        # a query still over max_query_ms may be fixed by adding one.
        "blocked": [w for w in why_not if "max_query_ms" not in w],
    }
    option.update(tradeoff(option, serving, preds, obj))
    return option, preds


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
        "build_bytes": ({"basis": "predicted", "method": "bytes the build reads, an upper bound",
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
           for k in ("usd_per_day", "warehouse_usd_per_day", "credible_usd_per_day",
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


SLOW_QUERY_MS = 1000.0   # a query a person waits for, when [performance] slow_query_ms is unset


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


def latency_key(o: dict[str, Any]) -> tuple[float, float, float, float]:
    """What the `latency` objective lowers, most important first: the share
    of runs over `slow_query_ms`, the p95, the p50, then the mean (so a table
    that speeds up a query between the two percentiles still counts)."""
    inf = math.inf
    return (o["slow_share_after"],
            o["p95_after_ms"] if o["p95_after_ms"] is not None else inf,
            o["p50_after_ms"] if o["p50_after_ms"] is not None else inf,
            o["mean_after_ms"])


EXACT_LIMIT = 12   # candidates tried in every combination: 4,096 scorings, a few seconds on 70 queries


def choose(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
           obj: dict[str, Any], goal: str = "fastest") -> tuple[list[dict[str, Any]], str]:
    """The set of tables that makes the workload fastest, and how it was found.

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

    def candidate(t: dict[str, Any]) -> bool:
        mine = [r for r in live if covers(t, r)[0]]
        why = ("a model change, and allow_model_changes is off" if t.get("model_change") and not allow
               else "answers no live query" if not mine
               else "large and unmeasured, so its read time is a guess"
               if costmodel.unmeasured_large(t, mine, obj)
               else "makes no query faster by more than the noise band"
               if obj["objective"] == "latency" and not any(
                   costmodel.read_forecast(t, r, obj)["ms"] < r["median_ms"] * (1 - band) for r in mine)
               else None)
        if why:
            left_out[t.get("name") or f"{t['kind']} {t['source']}"] = why
        return why is None
    useful = [t for t in tables if candidate(t)]
    # A stored copy of a source the live queries read through a join answers
    # nothing itself, and is what lets a stored copy of the joining source
    # answer them.
    joined = {s for r in live for s in joined_sources(r, obj)}
    useful += [t for t in tables if t["kind"] == "materialized" and t["source"] in joined
               and t not in useful and (allow or not t.get("model_change"))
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
            return [], (f"no candidate table answers {', '.join(stuck[:5])}, which run over "
                        f"max_query_ms live: fix the query or the model, not a table")

    def rank(ts: list[dict[str, Any]]) -> tuple[dict[str, Any], tuple[Any, Any]]:
        o, _ = score(rows, ts, obj, "x")
        after: Any = o["objective_after"] if o["objective_after"] is not None else math.inf
        spend: Any = o["usd_per_day"] if o["usd_per_day"] is not None else o["warehouse_ms_per_day"]
        if obj["objective"] == "latency":
            # Build time breaks a tie and is never traded for speed: it is a
            # limit (max_build_ms_per_day), checked by score().
            after = latency_key(o)
            spend = (len(ts), o["build_ms_per_day"]) if goal == "fastest" else (spend, len(ts))
        # `cheapest` is the same search with the two keys swapped.
        return o, ((after, spend) if goal == "fastest" else (spend, after))

    def affordable(o: dict[str, Any]) -> bool:
        # A step the greedy search may take: nothing it adds breaks a rule no
        # later table can fix. A missing base table is the exception, since
        # the next step can add it.
        return not [b for b in o["blocked"] if not b.startswith("needs ")]

    if len(useful) <= EXACT_LIMIT:
        best, best_key = None, None
        for mask in range(1 << len(useful)):
            ts = [t for i, t in enumerate(useful) if mask >> i & 1]
            o, key = rank(ts)
            if o["feasible"] and (best_key is None or key < best_key):
                best, best_key = ts, key
        if best is None:
            return [], "no combination of the candidates meets every limit"
        if not useful:
            return [], ("no table is a candidate: " + "; ".join(f"{n}: {w}" for n, w in left_out.items())
                        if left_out else "no table to choose from")
        return best, f"exact: every combination of {len(useful)} candidates tried"
    chosen: list[dict[str, Any]] = []
    improved = True
    while improved:
        improved = False
        # Add the table that improves the key most...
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
        # ...then drop any table whose removal improves it, since an early
        # pick can stop paying once later ones answer its queries. Repeat
        # until neither helps.
        for t in list(chosen):
            rest = [x for x in chosen if x is not t]
            o, key = rank(rest)
            if (o["feasible"] or not rank(chosen)[0]["feasible"]) and key < rank(chosen)[1]:
                chosen = rest
                improved = True
    ok = rank(chosen)[0]["feasible"]
    return (chosen if ok else []), (f"greedy over {len(useful)} candidates: not proven the {goal}"
                                   + ("" if ok else "; it found none that meets every limit"))


def options(rows: list[dict[str, Any]], tables: list[dict[str, Any]],
            obj: dict[str, Any], candidate: bool) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The options a person chooses from, ranked by the objective (lowest
    first), feasible ones before the rest:

    - `baseline`: today, every query as it is answered now;
    - each table alone, and every table together;
    - `fastest`: the lowest objective within every limit set;
    - `fastest-100`, `fastest-110`, `fastest-150`: the same, spending at most
      100%, 110% and 150% of today's cost, when no budget is set, so a person
      who has not said what speed is worth sees what each step buys;
    - `cheapest`: the lowest cost, which can be below today's.

    Today's cost (`baseline_usd`) is what `max_cost_vs_baseline` is a share of."""
    base, _ = score(rows, [], obj, "baseline")
    obj = {**obj, "baseline_usd": base["usd_per_day"]}
    sets: list[tuple[str, list[dict[str, Any]], str | None]] = [("baseline", [], None)]
    if candidate:
        sets.append(("candidate", tables, None))
    else:
        sets += [(f"{t['kind']}-{t['source']}-{'-'.join(t.get('grain') or []) or 'all'}", [t], None)
                 for t in tables]
        if len(tables) > 1:
            sets.append(("all", tables, None))
    failed: list[tuple[str, str]] = []
    if tables:
        goals = [("fastest", obj, "fastest")]
        # The cost options are for a person who asked for a cost goal. Under
        # `latency` there is one pick: the fastest set within the limits.
        priced = base["usd_per_day"] is not None and obj["objective"] != "latency"
        if priced and not obj.get("max_cost_vs_baseline") and not obj.get("max_usd_per_day"):
            goals += [(f"fastest-{round(step * 100)}", {**obj, "max_cost_vs_baseline": step},
                       "fastest") for step in costmodel.BUDGET_STEPS]
        if priced:
            goals.append(("cheapest", obj, "cheapest"))
        found: list[list[dict[str, Any]]] = []
        for name, o, goal in goals:
            ts, how = choose(rows, tables, o, goal)
            if goal == "cheapest" and found:
                # The greedy search is not proven best, so the cheapest is the
                # cheapest of everything found, its own pick included.
                def spend(x: list[dict[str, Any]]) -> tuple[bool, float]:
                    sc, _ = score(rows, x, o, "x")
                    return (not sc["feasible"], sc["usd_per_day"] if sc["usd_per_day"] is not None
                            else sc["warehouse_ms_per_day"])
                best = min([ts, *found], key=spend)
                if best is not ts:
                    ts, how = best, how + "; a pick from the fastest search was cheaper"
            if ts or goal == "cheapest":
                sets.append((name, ts, how))
                found.append(ts)
            else:
                failed.append((name, how))
    # One row per distinct set of tables: when the fastest, the cheapest and a
    # budget step pick the same tables, they are one option with several
    # names (`also`), so the person compares real choices.
    merged: list[tuple[str, list[dict[str, Any]], str | None]] = []
    also: dict[str, list[str]] = {}
    seen: dict[tuple[str, ...], str] = {}
    order = {"baseline": 0, "candidate": 1, "fastest": 2, "cheapest": 3}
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
    for name, how in failed:
        opts.append({**score(rows, [], obj, name)[0], "feasible": False,
                     "why_not": how, "how_found": how})
    preds = [p for (_, ps), _ in got for p in ps]
    opts.sort(key=lambda o: (not o["feasible"], o["option"] != "fastest",
                             latency_key(o) if obj["objective"] == "latency" else
                             (o["objective_after"] if o["objective_after"] is not None else math.inf),
                             o["build_ms_per_day"], o["option"]))
    return opts, preds


# ------------------------------------------------------------------ check (learn)

def check(sim: dict[str, Any], replay_rows: list[dict[str, Any]],
          builds: list[dict[str, Any]] | None = None, option: str | None = None) -> dict[str, Any]:
    """Each guess of the simulation's first non-baseline option against a
    replay of the built candidate: which table answered each query and in how
    long, and what each table took to build (`builds`, the replay's
    `materialization.builds`).

    `guesses` ranks the three estimates by how far each moved the predicted
    warehouse time a day, so the one to improve first is on top. `calibration`
    is what was measured, for the next `simulate --calibrate`."""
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
    in_replay = ({(rules.kind(r), src(r)) for r in replay_rows
                  if rules.kind(r) not in (rules.LIVE, None)}
                 | {(k.get("kind"), src(r)) for r in replay_rows for k in r.get("skipped") or []
                    if k.get("kind")})
    planned = {(t.get("kind"), t.get("source")) for t in opt.get("tables") or []}
    absent = sorted(f"{k} of {s_}" for k, s_ in planned - in_replay)
    if planned and not planned & in_replay:
        raise SystemExit(
            f"Invalid --against: the replay never used any of {opt['option']}'s tables "
            f"({', '.join(absent)}), so it measured a different build and can check nothing "
            f"here. Fix: build the option's tables, replay them, and check against that replay")
    out, skipped = [], []
    for p in sim["predictions"]:
        if p["option"] != opt["option"] or p["qid"] not in measured:
            continue
        m = measured[p["qid"]]
        got = (rules.kind(m), src(m))
        if (p.get("answered_by") not in (None, rules.LIVE)
                and (p["answered_by"], p.get("source")) not in in_replay) or (
                got[0] not in (rules.LIVE, None) and got not in planned):
            skipped.append(p["qid"])
            continue
        kind = (m.get("served_by") or {}).get("kind")
        warm = m.get("min_ms") if m.get("min_ms") is not None else m["median_ms"]
        lo, hi = p.get("low_ms"), p.get("high_ms")
        out.append({"qid": p["qid"], "count": p.get("count") or 1,
                    "predicted_covered": p["covered"],
                    "answered_by_table": kind not in ("live", None),
                    "method": p.get("method"),
                    "predicted_ms": p["predicted_ms"], "measured_ms": m["median_ms"],
                    "warm_ms": warm,
                    # A table read is forecast warm, so its band is checked
                    # against the warm call.
                    "in_band": None if lo is None or hi is None else lo <= warm <= hi,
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
    if refused:
        calibration["refused_fields"] = {k: sorted(v) for k, v in refused.items()}
    banded = [c for c in hits if c["in_band"] is not None]
    return {"option": opt["option"], "queries": len(out), "coverage_wrong": wrong,
            "tables_not_in_replay": absent, "skipped": skipped,
            "table_reads": len(hits),
            "table_reads_in_band": sum(1 for c in banded if c["in_band"]),
            "out_of_band": [{k: c[k] for k in ("qid", "method", "predicted_ms", "warm_ms")}
                            for c in banded if not c["in_band"]],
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
    for t in pkg.rglob("*.tmpl"):
        t.rename(t.with_name(t.name[:-len(".tmpl")]))
    write_csvs(pkg, sim)
    with (pkg / "assumptions.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["kind", "text"])
        w.writerow(["objective", report(sim).splitlines()[0].capitalize() + "."])
        for a in sim["assumptions"]:
            w.writerow(["assumption", a])
    return pkg


def history_options(sim: dict[str, Any], named: list[str] | None = None) -> list[str]:
    """The options worth keeping as forecasts: the baseline and what the
    chooser picked (an option with `how_found`), plus any named. A forecast
    of every single-table candidate would bury the ones a change ships."""
    names = {o["option"] for o in sim["options"]}
    unknown = sorted(set(named or []) - names)
    if unknown:
        raise SystemExit(f"Invalid --history-option {', '.join(unknown)}: {sim['label']} has no such "
                         f"option. Fix: one of {', '.join(sorted(names))}")
    return [o["option"] for o in sim["options"]
            if o["option"] == "baseline" or o.get("how_found") or o["option"] in (named or [])]


def history_rows(sim: dict[str, Any], package: str | None, at: str,
                 options: list[str] | None = None) -> tuple[list, list]:
    """The simulation as forecast history: one prod_queries row per run of
    each query a day (a query that ran 3 times is 3 rows) and one
    prod_table_builds row per build a day, each with `scenario`
    <simulation>:<option>. The history model reads them with the same
    measures as what happened, so a forecast and its outcome compare in one
    query, and every existing view still reads only `actual` rows."""
    on_credible = sim["objective"].get("table_storage") in ("credible", "either")
    queries, builds = [], []
    for o in sim["options"]:
        if options is not None and o["option"] not in options:
            continue
        scenario = f"{sim['label']}:{o['option']}"
        for p in (p for p in sim["predictions"] if p["option"] == o["option"]):
            table = p.get("answered_by") not in (rules.LIVE, None)
            for i in range(int(p.get("count") or 1)):
                queries.append({
                    "execution_id": f"pred|{scenario}|{p['qid']}|{i}", "at": at,
                    "package": package, "source": p.get("source"), "origin": "forecast",
                    "served_by": p.get("answered_by"), "table_id": p.get("table"),
                    "duration_ms": p["predicted_ms"], "low_ms": p.get("low_ms"),
                    "high_ms": p.get("high_ms"),
                    "bytes_scanned": p.get("bytes"), "status": "ok",
                    "engine": "credible" if table and on_credible else "warehouse",
                    "shape_key": p["qid"], "scenario": scenario})
        per_day = o.get("refreshes_per_day") or 0
        for b in o.get("builds") or []:
            for i in range(max(1, math.ceil(per_day))):
                builds.append({
                    "build_id": f"pred|{scenario}|{b['table']}|{i}", "package": package,
                    "table_id": b["table"], "source": b["source"], "kind": b["kind"],
                    "grain": b["grain"], "started_at": at, "build_ms": b["ms"],
                    "bytes_scanned": b["bytes"], "status": "ok",
                    "storage_destination": "credible" if on_credible else None,
                    "scenario": scenario})
    return queries, builds


def to_history(cfg: Any, sim: dict[str, Any], at: str,
               named: list[str] | None = None) -> tuple[int, int]:
    """Append the simulation's forecast rows to the set's history tables.
    Rows are keyed by simulation, option and query, so writing the same
    simulation again adds nothing."""
    from optimization_package import APPENDED, append, install_for, read
    data = install_for(cfg)
    q, b = history_rows(sim, cfg.get("model", "package"), at, history_options(sim, named))
    counts = []
    for table, key, rows in (("prod_queries", "execution_id", q), ("prod_table_builds", "build_id", b)):
        have = {r[key] for r in read(data / f"{table}.csv")}
        new = [r for r in rows if r[key] not in have]
        append(data / f"{table}.csv", APPENDED[table][2], new)
        counts.append(len(new))
    return counts[0], counts[1]


def report(sim: dict[str, Any]) -> str:
    o = sim["objective"]
    budget = []
    if o.get("max_cost_vs_baseline"):
        budget.append(f"at most {o['max_cost_vs_baseline']:.0%} of today's cost")
    if o.get("max_usd_per_day"):
        budget.append(f"at most ${o['max_usd_per_day']:g} a day")
    limits = ((f", data at most {o['max_staleness_hours']:g} h old" if o["max_staleness_hours"] else "")
              + (f", builds at most {o['max_build_ms_per_day']:g} ms a day" if o["max_build_ms_per_day"] else "")
              + "".join(f", {b}" for b in budget)
              + (f", every query under {o['max_query_ms']:g} ms" if o.get("max_query_ms") else ""))
    latency = o["objective"] == "latency"
    if latency:
        stale = o["max_staleness_hours"]
        lines = [f"goal: lower the latency of each query, with every answer unchanged: the share of runs over "
                 f"{span(o.get('slow_query_ms') or SLOW_QUERY_MS)}, then the p95, then the p50. Limits, not costs "
                 f"to net against the time saved: tables refresh "
                 + ("daily" if stale == 24 else "hourly" if stale == 1 else f"every {stale:g} h" if stale
                    else "hourly")
                 + (f", and a day's builds take at most {span(o['max_build_ms_per_day'])} of warehouse time"
                    if o["max_build_ms_per_day"] else ", with no build budget")
                 + "".join(f", {b}" for b in budget)
                 + (f", every query under {o['max_query_ms']:g} ms" if o.get("max_query_ms") else "")]
    else:
        lines = [f"objective: lower {o['objective']}" + limits]
    base = next((x for x in sim["options"] if x["option"] == "baseline"), None)
    if base and base.get("cost_method"):
        lines.append(f"cost: {base['cost_method']}; today ${base['usd_per_day']:.4g} a day"
                     if base["usd_per_day"] is not None else f"cost: {base['cost_method']}")
    dec = sim.get("declared") or {}
    for src, where in sorted((dec.get("materialized") or {}).items()):
        lines.append(f"declared: a stored copy of {src}" + (f" (storage={where})" if where else "")
                     + "; its effect is measured only on a host, so it is not proposed again")
    for src, grain in sorted((s_, tuple(g_)) for s_, g_ in dec.get("rollups") or []):
        lines.append(f"declared: a rollup of {src} at [{', '.join(grain)}]; its effect is measured only on a "
                     f"host, so it is not proposed again")
    if sim.get("dry_run"):
        lines.append({"serves": "dry run: its tables would serve (R predict --dry-run serves)",
                      "no_table_serves": "dry run: no table would serve (R reject --reason no_table_serves)",
                      "not_checkable": "dry run: not checkable here. Every storage= table was refused as "
                                       f"{NOT_CHECKABLE_REASON} over a proxy to a host, which says nothing "
                                       "about the host. Record it with R predict --dry-run not_checkable and "
                                       "measure it on a host; never reject it as no_table_serves"}[sim["dry_run"]])
    for src in sim.get("unsized_sources") or []:
        lines.append(f"build of a stored copy of {src}: its bytes and time are a guess (the largest query "
                     f"on {src}), because [performance] source_bytes does not size {src}. Fix: read the "
                     f"table's size through the stats API (the search_database_schema tool with "
                     f"tableName), or dry-run the build SQL, and set source_bytes = {{ {src} = <bytes> }}")
    for t in sim.get("predicted_refusals") or []:
        lines.append(f"predicted refusal ({t['code']}): {t['why']}")
    for src, b in (sim.get("gate_blocked") or {}).items():
        lines.append(f"{rules.STRING_GATE_SAYS}: {src} ({b['reason']} on {', '.join(map(str, b['qids'][:5]))}"
                     + (f"; the router said: {b['detail']}" if b.get("detail") else "") + "). "
                     + (f"Not proposed: {', '.join(b['tables'])}. " if b.get("tables") else "")
                     + rules.STRING_GATE_FIX[0].upper() + rules.STRING_GATE_FIX[1:] + ".")
    lines.append("")
    for x in sim["options"]:
        band = (f" [{x['objective_low']:g} to {x['objective_high']:g}]"
                if x.get("objective_low") is not None and x["objective_low"] != x["objective_high"] else "")
        usd = ("" if x["usd_per_day"] is None else
               f", ${x['usd_per_day']:.4g}/day (warehouse ${x['warehouse_usd_per_day']:.4g}, "
               f"Credible ${x['credible_usd_per_day']:.4g}"
               + (f", storage ${x['storage_usd_per_day']:.4g}" if x.get("storage_usd_per_day") else "")
               + ")")
        gb = (f", bytes scanned not reported ({x.get('bytes_unreported')} queries or builds)"
              if x.get("warehouse_bytes_per_day") is None
              else f", {x['warehouse_bytes_per_day'] / 1e9:,.0f} GB/day scanned")
        name = x["option"] + (f" (= {', '.join(x['also'])})" if x.get("also") else "")
        if latency:
            size = f", stores {x['stored_bytes'] / 1e9:.3g} GB" if x.get("stored_bytes") else ""
            build = ("" if not x.get("tables") else
                     f"; build {span(x['build_ms'])} a refresh, {x['refreshes_per_day']:g} a day = "
                     f"{span(x['build_ms_per_day'])} a day"
                     + (f" of {span(x['max_build_ms_per_day'])}" if x.get("max_build_ms_per_day") else "")
                     + size)
            lines.append(f"  {'ok ' if x['feasible'] else 'NO '} {name:<40} "
                         f"p50 {span(x['p50_before_ms'])} -> {span(x['p50_after_ms'])}, "
                         f"p95 {span(x['p95_before_ms'])} -> {span(x['p95_after_ms'])}, "
                         f"over {span(x['slow_query_ms'])}: {x['slow_share_before']:.0%} -> "
                         f"{x['slow_share_after']:.0%} of runs; {x['faster_queries']} faster, "
                         f"{x['covered']} answered by a table{build}{usd}"
                         + (f"  ({x['why_not']})" if x["why_not"] else ""))
            continue
        lines.append(f"  {'ok ' if x['feasible'] else 'NO '} {name:<40} "
                     f"{o['objective']} {x['objective_before']} -> {x['objective_after']}{band}, "
                     f"{x['covered']} queries answered by a table{gb}{usd}"
                     + (f"  ({x['why_not']})" if x["why_not"] else ""))
    best = next((x for x in sim["options"] if x["option"] == "fastest" and x["feasible"]), None)
    if latency:
        if best and best.get("tables"):
            lines += ["", "fastest stores or builds: " + "; ".join(
                f"{table_name(t)}" + (f" ({t['rows']:,.0f} rows)" if t.get("rows") is not None else "")
                for t in best["tables"])]
        elif any(x.get("tables") for x in sim["options"]):
            lines += ["", "fastest is the model as it is: no table here is forecast to make a query faster by "
                          "more than the noise band within the limits. Each option above says why."]
        lines += per_query(sim, "fastest")
    if best:
        methods: dict[str, int] = {}
        for pr in sim["predictions"]:
            if pr["option"] == "fastest" and pr["covered"]:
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
                    f". A stored copy of {c['source']}: {span(c['before_ms'])} -> {span(c['predicted_ms'])} "
                    f"({c['method']})" if c["covered"] else
                    f". A stored copy of {c['source']} alone does not answer it: {c['why_not']}")
            lines.append(f"  {r['qid']}: {r['why']}{said}")
    for x in sim["options"]:
        if x.get("how_found") and x["option"] in ("fastest", "cheapest"):
            lines.append(f"\n{x['option']}: {x['how_found']}")
    lines += ["", "assumptions:"] + [f"  - {a}" for a in sim["assumptions"]]
    return "\n".join(lines)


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
        out.append(f"  {p['qid'][:40]:40s} {span(p['before_ms']):>9} -> {span(p['predicted_ms']):>9}"
                   + (f" ({span(p['low_ms'])} to {span(p['high_ms'])})" if moved else "")
                   + (f"  {p['answered_by']}: {p['method']}" if p["covered"] else
                      f"  live: {p['why_not'] or 'no table in this option answers it'}"))
    return out


def assumptions(obj: dict[str, Any], tier: str) -> list[str]:
    stale = obj["max_staleness_hours"]
    rates = obj.get("cache_hit_rate") or {}
    out = [
        ("a table read is forecast, best first: measured in a replay of the built table "
         "(--measured); a table of at most "
         f"{obj.get('small_table_rows') or costmodel.SMALL_TABLE_ROWS:,.0f} rows in "
         f"table_read_ms = {obj['table_read_ms']:g} ms; a larger stored copy of a source from its rows "
         "(--count-rows) at "
         f"{obj.get('stored_scan_rows_per_second') or costmodel.STORED_SCAN_ROWS_PER_SECOND:,.0f} rows a "
         "second, or "
         f"{obj.get('stored_distinct_rows_per_second') or costmodel.STORED_DISTINCT_ROWS_PER_SECOND:,.0f} "
         "for a distinct count, within 4 times either way (speeds measured on Credible dev; set "
         "stored_scan_rows_per_second and stored_distinct_rows_per_second once this target's copy is "
         "measured); any other large table, unmeasured, at its live time (no gain)"),
        ("Publisher cannot simulate a read of a stored source: its dry run says whether the table "
         "would build and serve and how large it would be, not how long a query on it takes or how "
         "long its build runs, and a draft cannot build one. Both are measured only after a person "
         "publishes"),
        ("a stored copy is as of its build: a confirm replay compares it with the baseline on the "
         "same data, and a difference on a source whose data moved since is not a changed answer"),
        "a build takes about as long as the slowest live query on the same source",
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
         if (obj.get("credible_usd_per_gb_month") or obj.get("usd_per_gb_month"))
         else "storage is not priced: set credible_usd_per_gb_month (or usd_per_gb_month)"),
        *([f"calibrated from {obj['calibratedFrom']}: table_read_ms and build_factor = "
           f"{obj.get('build_factor', 1):g} are what that check measured"]
          if obj.get("calibratedFrom") else []),
        (f"table_storage is {obj.get('table_storage') or 'warehouse'}: "
         + ("table reads and builds run on the warehouse"
            if obj.get("table_storage") in (None, "warehouse") else
            "live queries and builds run on the warehouse; Credible answers from its tables and "
            "writes them for the whole build, at "
            + (f"credible_usd_per_compute_hour = {obj['credible_usd_per_compute_hour']:g}"
               if obj.get("credible_usd_per_compute_hour")
               else "no price (credible_usd_per_compute_hour is unset, so $0)"))),
        *(["Credible's free allowance comes off first (credible_free_*): it is the organization's, "
           "so this is right only when this package is all it runs"]
          if obj.get("credible_free_compute_hours_per_month") or obj.get("credible_free_storage_gb")
          else []),
    ]
    if costmodel.billing(obj) == "uptime":
        out.append("the warehouse bills while running: queries are spread evenly over "
                   f"active_hours_per_day = {obj.get('active_hours_per_day') or 10:g}; real "
                   "traffic bunches up, so check against its own bill")
    if tier == "estimate":
        out.append("which queries a rollup answers follows the router's grain rule, and which "
                   "measures it can merge (a sum, count(), min, max, and arithmetic over them) "
                   "is read from the model's text; a dry run or a build is the router's own word")
    return out


def count_rows(cfg: Any, rows: list[dict[str, Any]], tables: list[dict[str, Any]],
               cache: pathlib.Path | None = None, obj: dict[str, Any] | None = None) -> list[str]:
    """Count each candidate table's rows with one one-row query on the live
    source: the groups of a rollup's grain, or the source's rows for a stored
    copy. Each count scans about what the build would, so it is not free: a
    count is kept in `cache` (by package, source and grain) and not repeated.
    Delete the file to count again after the data changes. Sets `rows` on
    each table; returns what failed.

    A grain the count cannot name (a private field, which a query from
    outside the source may not use) is counted as its source's rows: the
    most groups it can have. A table whose count failed is marked
    `rows_count_failed`, so it is never taken for a small one."""
    known: dict[str, Any] = json.loads(cache.read_text()) if cache and cache.is_file() else {}
    sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
    import publisher_rest  # noqa: E402
    model_of = {}
    for r in rows:
        src = (r.get("shape") or {}).get("sourceName")
        if src and src not in model_of:
            model_of[src] = r.get("modelPath")
    # A source read only through a join is counted through the model file of
    # a query that joins it.
    for r in rows:
        for src in joined_sources(r, obj or {}):
            model_of.setdefault(src, r.get("modelPath"))
    failed = []
    for t in tables:
        if t.get("rows") is not None:
            continue
        grain = t.get("grain") or []
        key = "|".join([str(cfg.get("model", "package")), t["kind"], t["source"], *grain])
        if key in known:
            t["rows"], t["rows_method"] = known[key], "counted (cached)"
            continue
        whole = f"run: {t['source']} -> {{ aggregate: rows__ is count() }}"
        tries = [(whole, "counted")]
        if t["kind"] == "rollup" and grain:
            by = ", ".join(f"g{i}__ is {g}" for i, g in enumerate(grain))
            tries = [(f"run: {t['source']} -> {{ group_by: {by}; aggregate: n__ is count() }} "
                      f"-> {{ aggregate: rows__ is count() }}", "counted"),
                     (whole, "at most its source's rows (the grain could not be counted)")]
        errs = []
        for q, how in tries:
            try:
                got = publisher_rest.query(cfg.model_publisher(), cfg.get("model", "environment"),
                                           cfg.get("model", "package"),
                                           model_of.get(t["source"]) or "index.malloy", q)
            except Exception as e:  # noqa: BLE001 - one failed count leaves that table unknown
                body = e.read().decode(errors="replace")[:300] if hasattr(e, "read") else ""
                errs.append(f"{str(e)[:200]} {body}".strip())
                continue
            t["rows"] = got[0]["rows__"] if got else None
            t["rows_method"] = how
            known[key] = t["rows"]
            break
        else:
            t["rows"], t["rows_count_failed"] = None, True
            failed.append(f"{t['source']} [{', '.join(grain)}]: {errs[0]}"
                          + ("; its source's rows could not be counted either" if len(errs) > 1 else ""))
    if cache:
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_text(json.dumps(known, indent=1, sort_keys=True) + "\n")
    return failed


def hand_tables(given: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The tables a person wrote in a --tables file: the candidates the
    search chooses from. One that names the queries it answers (`answers`)
    is a new source the queries are rewritten to read, so a model change;
    one on a source the model has is an annotation on the model as it is.
    `model_change` set in the file wins either way."""
    return [{"tier": "hand", "grain": [], "measures": [], "model_change": t.get("answers") is not None, **t}
            for t in given]


def classify_rows(rows: list[dict[str, Any]], repo: pathlib.Path | None, obj: dict[str, Any]) -> None:
    """Mark each replayed query with what a rollup cannot hold of it
    (`unmergeable`), whether it counts distinct values (`distinct_count`),
    and the fields a grain needs to hold its distinct counts (`needs_grain`).
    Each query is read against its own source's measures, so a name two
    sources define differently is judged by the one the query ran on. Sets
    what proposed_tables reads on `obj`."""
    kinds = measure_kinds(repo)
    by_src = source_measure_kinds(repo)
    on = bool(obj.get("rollup_distinct_counts"))
    distinct = distinct_needs(repo) if on else {}
    distinct_src = source_distinct_needs(repo) if on else {}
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
        r["unmergeable"] = unmergeable(r.get("shape"), k)
        # A stored copy reads a distinct count far slower than a sum
        # (costmodel.stored_read_ms), so the forecast needs to know.
        r["distinct_count"] = any("distinct count" in w for w in r["unmergeable"])
        if d and r["unmergeable"]:
            # A rollup keeping one row per counted value can hold a distinct
            # count (Publisher #2140): the query is in reach when every measure
            # it needs resolves to fields a grain can carry.
            ms = [m.split(".")[-1] for m in (r.get("shape") or {}).get("measures") or []]
            got = [d.get(m) for m in ms]
            if ms and all(g is not None for g in got):
                r["needs_grain"] = sorted(set().union(*got))
                r["unmergeable"] = []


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
    ap.add_argument("--answers", action="store_true",
                    help="also propose a stored answer table per query (a model change: each query "
                         "is rewritten to read its own table)")
    ap.add_argument("--label", default=None)
    ap.add_argument("--to-history", action="store_true",
                    help="also write each option's forecast into the set's history tables, as "
                         "rows with scenario <label>:<option>, for the model to compare with what "
                         "happens after the change ships")
    ap.add_argument("--history-option", action="append", default=[],
                    help="with --to-history: also keep this option's forecast (repeatable); the "
                         "baseline and the chooser's picks are always kept")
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
                    (meta.get("materialization") or {}).get("builds"), a.option)
        out = sims / a.check / f"check-{a.against}.json"
        out.write_text(json.dumps(got, indent=1))
        print(f"{got['table_reads_in_band']} of {got['table_reads']} table reads warm inside their "
              f"forecast band")
        for c in got["out_of_band"][:10]:
            print(f"  outside: {c['qid']}: forecast {c['predicted_ms']} ms ({c['method']}), "
                  f"measured warm {c['warm_ms']} ms")
        print(f"{got['queries']} predictions checked against {a.against}: "
              f"{len(got['coverage_wrong'])} wrong about which table answers; a table answered in "
              f"{got['measured_table_read_ms']} ms (assumed {got['assumed_table_read_ms']:g}); "
              f"the build took {got['measured_build_ms']} ms (assumed {got['predicted_build_ms']})")
        if got["tables_not_in_replay"]:
            print(f"  ! the replay never used {', '.join(got['tables_not_in_replay'])}: "
                  f"{len(got['skipped'])} predictions about them (or about tables the option does "
                  f"not have) are left out")
        print("which guess was furthest off, in warehouse ms a day:")
        for g in got["guesses"]:
            print(f"  {g['error_ms_per_day']:+g}  {g['guess']}")
        print(f"next: simulate --from <replay> --calibrate {out}")
        for c in got["coverage_wrong"]:
            print(f"  {c['qid']}: predicted {'a table' if c['predicted_covered'] else 'live'}, "
                  f"measured {'a table' if c['answered_by_table'] else 'live'}"
                  + "".join(f"\n      router: {w[:200]}" for w in c.get("router_said") or []))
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
    obj["joins"] = model_joins(pathlib.Path(repo) if repo else None)
    obj["declared"] = declared_tables(pathlib.Path(repo) if repo else None)
    obj["extends"] = model_extends(pathlib.Path(repo) if repo else None)
    obj["join_aliases"] = join_aliases(pathlib.Path(repo) if repo else None)
    if not repo:
        print("note: no [model] repo, so every measure is assumed one a rollup can hold; "
              "set it to read which cannot (distinct counts, averages)", file=sys.stderr)
    classify_rows(rows, pathlib.Path(repo) if repo else None, obj)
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
    elif a.tables:
        tables = hand_tables(json.loads(a.tables.read_text()))
    else:
        tables = proposed_tables(rows, obj)
    if a.answers:
        tables += answer_tables(rows)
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
    if a.count_rows:
        for e in count_rows(cfg, rows, tables, sims / "row-counts.json", obj):
            print(f"  ! could not count {e}", file=sys.stderr)
    uncounted = sorted({t["source"] for t in tables if t["kind"] == "materialized" and t.get("rows") is None})
    if uncounted and not a.candidate:
        print(f"note: the rows of {', '.join(uncounted)} are not known, so a stored copy of each is shown "
              f"with no gain and never chosen. Fix: simulate --count-rows (one count() a source)",
              file=sys.stderr)
    tier = "dry-run" if a.candidate else "hand" if a.tables else "estimate"
    opts, preds = options(rows, tables, obj, bool(a.candidate))
    label = a.label or sim_label(a.from_run)
    sim_stuck = [{"qid": r["qid"], "why": "; ".join(r["unmergeable"]),
                  "weighted_ms": r["median_ms"] * (r.get("count") or 1)}
                 for r in rows if r.get("unmergeable")]
    sim = {"label": label, "from": a.from_run, "candidate": str(a.candidate) if a.candidate else None,
           "served": a.served,
           "unmergeable": sim_stuck,
           "weighted_ms": sum(r["median_ms"] * (r.get("count") or 1) for r in rows),
           # The replay's time split by the surface that asked each query,
           # when its workload named one (rules.by_surface).
           "weighted_ms_by_surface": rules.by_surface(rows),
           "tier": tier, "objective": obj, "assumptions": assumptions(obj, tier),
           "packageErrors": errors, "options": opts, "predictions": preds,
           "gate_blocked": blocked,
           "predicted_refusals": [p_ for t in tables for p_ in t.get("predicted_refusals") or []],
           # Stored copies whose build bytes are a guess: [performance]
           # source_bytes does not size their source.
           "dry_run": dry_run_outcome(tables) if a.candidate else None,
           "unsized_sources": sorted({t["source"] for t in tables if t.get("kind") == "materialized"
                                      and t.get("build_bytes") is None
                                      and (obj.get("source_bytes") or {}).get(t["source"]) is None}),
           "declared": {"materialized": obj.get("declared", {}).get("materialized") or {},
                        "rollups": sorted(list(r) for r in obj.get("declared", {}).get("rollups") or [])}}
    write(sims / label, sim)
    print(report(sim))
    if a.to_history:
        import datetime
        nq, nb = to_history(cfg, sim, datetime.datetime.now(datetime.timezone.utc)
                            .isoformat(timespec="seconds"), a.history_option)
        print(f"\nforecast history: {nq} query rows and {nb} build rows, scenario {label}:<option>")
    if a.package:
        print(f"\noptions app: {write_package(sims / label, sim)}")
    for e in errors:
        print(f"  ! the candidate package reports: {e}")
    print(f"\n{sims / label / 'options.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
