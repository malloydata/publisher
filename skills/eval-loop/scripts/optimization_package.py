#!/usr/bin/env python3
"""The optimization package: its tables, and laying it down. Stdlib only.

One package beside each served package (reference/optimization-loop.md),
at `[optimization] package_dir`, default `<workdir>/packages/optimization-<set>`:

  history.malloy          model 1: production (ingest_logs.py, judge_sample.py)
  optimization.malloy     model 2: what the loop tried (build_history.py, predictions.py)
  public/                 the data app: production quality, what the loop changed, whether it worked
  data/<table>.csv        every table below

It is never inside the served package and is served where the answerer
cannot reach it, because it holds verdicts. Judging sets and their runs live
in the workdir, not here: a run's model snapshot inside a package stops it
loading.

This module is the one definition of each table's columns. Two kinds:

- APPENDED (production and predictions): rows are added once, by key, and
  never rewritten. A hosted run loads the same CSVs.
- REBUILT (the eval-run views): rewritten from the runs on every
  `eval.py history`, so two people building from the same runs get the same
  tables.
"""
from __future__ import annotations

import csv
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import rules  # noqa: E402
TEMPLATE = HERE.parent / "templates" / "optimization-package"

# The one definition of every table: its key, its timestamp column, and its
# columns with their DuckDB types, in order. The CSV headers, ingest, and the
# two models' column lists (rendered by install() into each `{{read:<table>}}`)
# all come from here.
#
# `scenario` is `actual` for what happened, or the name of the option a
# simulation predicted the row for: the models compute every metric the same
# way for both, so a forecast and its outcome compare with one group_by.
TABLES: dict[str, dict[str, Any]] = {
    # Model 1, written by ingest_logs.py.
    "prod_turns": {"key": ('turn_id',), "at": 'at', "columns": {
        "turn_id": "VARCHAR", "session_id": "VARCHAR", "at": "TIMESTAMP",
        "environment": "VARCHAR", "package": "VARCHAR", "model_version": "VARCHAR",
        "client": "VARCHAR", "question": "VARCHAR", "n_get_context": "INTEGER",
        "n_execute": "INTEGER", "n_errors": "INTEGER", "tokens": "BIGINT", "cost_usd": "DOUBLE",
        "kind": "VARCHAR",}},
    "prod_transcripts": {"key": ('turn_id',), "at": '', "columns": {
        "turn_id": "VARCHAR", "transcript": "VARCHAR",}},
    "prod_queries": {"key": ('execution_id',), "at": 'at', "columns": {
        "execution_id": "VARCHAR", "at": "TIMESTAMP", "environment": "VARCHAR",
        "package": "VARCHAR", "model_version": "VARCHAR", "model_path": "VARCHAR",
        "source": "VARCHAR", "query_text": "VARCHAR", "origin": "VARCHAR", "turn_id": "VARCHAR",
        "served_by": "VARCHAR", "table_id": "VARCHAR", "duration_ms": "DOUBLE",
        "bytes": "BIGINT", "status": "VARCHAR", "engine": "VARCHAR", "bytes_scanned": "BIGINT",
        "execution_ms": "DOUBLE", "row_count": "BIGINT", "shape_key": "VARCHAR",
        "given_names": "VARCHAR", "scenario": "VARCHAR", "low_ms": "DOUBLE", "high_ms": "DOUBLE",}},
    "prod_table_builds": {"key": ('build_id',), "at": 'started_at', "columns": {
        "build_id": "VARCHAR", "package": "VARCHAR", "model_version": "VARCHAR",
        "table_id": "VARCHAR", "source": "VARCHAR", "kind": "VARCHAR", "grain": "VARCHAR",
        "started_at": "TIMESTAMP", "build_ms": "DOUBLE", "rows": "BIGINT", "bytes": "BIGINT",
        "status": "VARCHAR", "bytes_scanned": "BIGINT", "storage_destination": "VARCHAR",
        "scenario": "VARCHAR",}},
    "model_versions": {"key": ('package', 'version'), "at": 'published_at', "columns": {
        "package": "VARCHAR", "version": "VARCHAR", "commit": "VARCHAR",
        "published_at": "TIMESTAMP",}},
    # Model 1, written by judge_sample.py collect.
    "prod_judgments": {"key": ('turn_id', 'metric_version', 'scenario'), "at": 'judged_at', "columns": {
        "turn_id": "VARCHAR", "judged_at": "TIMESTAMP", "run_id": "VARCHAR",
        "judge_version": "VARCHAR", "metric_version": "VARCHAR", "sampled_because": "VARCHAR",
        "verdict": "VARCHAR", "right": "BOOLEAN", "failure_code": "VARCHAR",
        "component": "VARCHAR", "owner": "VARCHAR", "note": "VARCHAR", "basis": "VARCHAR",
        "question_group": "VARCHAR", "judged_turn": "VARCHAR", "user_signal": "VARCHAR",
        "depends_on": "VARCHAR", "key_kind": "VARCHAR", "retrieval_recall": "DOUBLE",
        "scenario": "VARCHAR",}},
    # Model 2, written by predictions.py.
    "predictions": {"key": ('prediction_id',), "at": 'made_at', "columns": {
        "prediction_id": "VARCHAR", "made_at": "TIMESTAMP", "loop": "VARCHAR",
        "made_from": "VARCHAR", "candidate_commit": "VARCHAR", "pr_url": "VARCHAR",
        "metric": "VARCHAR", "metric_version": "VARCHAR", "baseline": "DOUBLE",
        "predicted": "DOUBLE", "low": "DOUBLE", "high": "DOUBLE", "method": "VARCHAR",
        "min_n": "INTEGER", "check_after": "TIMESTAMP", "basis": "VARCHAR",}},
    "outcomes": {"key": ('prediction_id',), "at": 'checked_at', "columns": {
        "prediction_id": "VARCHAR", "checked_at": "TIMESTAMP", "version": "VARCHAR",
        "measured": "DOUBLE", "n": "INTEGER", "inside_range": "BOOLEAN", "gap": "DOUBLE",
        "note": "VARCHAR",}},
}

# Model 2's eval-run views, written by build_history.py: rewritten from the
# runs on every `eval.py history`.
REBUILT_TYPES: dict[str, dict[str, str]] = {
    "runs": {
        "run": "VARCHAR", "kind": "VARCHAR", "version": "VARCHAR", "experiment": "VARCHAR",
        "started": "TIMESTAMP", "slice": "VARCHAR", "full": "BOOLEAN", "passed": "INTEGER",
        "decided": "INTEGER", "cases": "INTEGER", "p50_ms": "DOUBLE", "total_ms": "DOUBLE",
        "slow": "INTEGER", "dataset_version": "INTEGER", "status": "VARCHAR",},
    "versions": {
        "version": "VARCHAR", "run": "VARCHAR", "passed": "INTEGER", "decided": "INTEGER",
        "vs": "VARCHAR", "fixed": "INTEGER", "broke": "INTEGER", "perf_run": "VARCHAR",
        "p50_ms": "DOUBLE", "total_ms": "DOUBLE", "faster": "INTEGER", "slower": "INTEGER",
        "rows_changed": "INTEGER", "total_ratio": "DOUBLE",},
    "tag_scores": {
        "run": "VARCHAR", "version": "VARCHAR", "experiment": "VARCHAR", "started": "TIMESTAMP",
        "tag": "VARCHAR", "passed": "INTEGER", "decided": "INTEGER",},
    "routines": {
        "label": "VARCHAR", "kind": "VARCHAR", "mode": "VARCHAR", "started": "TIMESTAMP",
        "finished": "TIMESTAMP", "exit": "INTEGER", "reason": "VARCHAR", "run": "VARCHAR",
        "passed": "INTEGER", "decided": "INTEGER", "total_ms": "DOUBLE", "cost_usd": "DOUBLE",
        "keys_verified": "BOOLEAN", "edits_tried": "INTEGER", "edits_accepted": "INTEGER",
        "branch": "VARCHAR",},
    "attempts": {
        "at": "TIMESTAMP", "outcome": "VARCHAR", "what": "VARCHAR", "issue": "VARCHAR",
        "targets": "INTEGER", "targets_fixed": "INTEGER", "regressions": "INTEGER",
        "failed_rule": "VARCHAR", "baseline": "VARCHAR", "candidates": "VARCHAR",
        "lines_changed": "INTEGER", "lesson": "VARCHAR",},
    "flips": {
        "version": "VARCHAR", "vs": "VARCHAR", "run": "VARCHAR", "vs_run": "VARCHAR",
        "qid": "VARCHAR", "question": "VARCHAR", "before": "VARCHAR", "after": "VARCHAR",},
    # The drill-down tables: every run's per-question record, built by
    # build_history.py from export_run.py's builders.
    "questions": {
        "set_name": "VARCHAR", "qid": "VARCHAR", "question": "VARCHAR", "tags": "VARCHAR",
        "split": "VARCHAR", "golden_kind": "VARCHAR", "golden_status": "VARCHAR",
        "golden_value": "VARCHAR", "rubric": "VARCHAR", "must_state": "VARCHAR",
        "derived_first": "VARCHAR", "derived_second": "VARCHAR", "verify_note": "VARCHAR",
        "canonical_query": "VARCHAR", "verify_query": "VARCHAR", "source_note": "VARCHAR",},
    "answers": {
        "run_id": "VARCHAR", "qid": "VARCHAR", "sample": "VARCHAR", "phase": "VARCHAR",
        "verdict": "VARCHAR", "passed": "BOOLEAN", "confidence": "DOUBLE", "split": "VARCHAR",
        "submitted": "BOOLEAN", "final_query": "VARCHAR", "n_get_context": "INTEGER",
        "n_execute": "INTEGER", "n_execute_errors": "INTEGER", "cost_usd": "DOUBLE",
        "num_turns": "INTEGER", "wall_seconds": "DOUBLE", "recall": "DOUBLE",
        "precision": "DOUBLE", "judge_reason": "VARCHAR", "error": "VARCHAR",},
    "answer_texts": {
        "run_id": "VARCHAR", "qid": "VARCHAR", "answer": "VARCHAR", "judge": "VARCHAR",
        "transcript": "VARCHAR",},
    "tool_calls": {
        "run_id": "VARCHAR", "qid": "VARCHAR", "seq": "INTEGER", "tool": "VARCHAR",
        "asked": "VARCHAR", "query": "VARCHAR", "returned": "VARCHAR", "n_returned": "INTEGER",
        "retrieval_mode": "VARCHAR", "error": "VARCHAR",},
    "issues": {
        "run_id": "VARCHAR", "issue_id": "VARCHAR", "qid": "VARCHAR", "primary_code": "VARCHAR",
        "component": "VARCHAR", "owner": "VARCHAR", "severity": "VARCHAR",
        "diagnosis": "VARCHAR", "status": "VARCHAR",},
    "timings": {
        "run_id": "VARCHAR", "qid": "VARCHAR", "tags": "VARCHAR", "source": "VARCHAR",
        "query": "VARCHAR", "median_ms": "DOUBLE", "min_ms": "DOUBLE", "max_ms": "DOUBLE",
        "query_cost_bytes": "BIGINT", "n_rows": "BIGINT", "count": "INTEGER", "error": "VARCHAR",
        "answered_by": "VARCHAR", "table_id": "VARCHAR", "skipped": "VARCHAR",
        "measures": "VARCHAR", "engine": "VARCHAR",},
    "options": {
        "simulation": "VARCHAR", "made_at": "TIMESTAMP", "option": "VARCHAR",
        "setpoints": "VARCHAR", "how_found": "VARCHAR", "kind": "VARCHAR", "tables": "VARCHAR",
        "model_change": "BOOLEAN", "feasible": "BOOLEAN", "why_not": "VARCHAR",
        "seconds_per_day": "DOUBLE", "seconds_low": "DOUBLE", "seconds_high": "DOUBLE",
        "baseline_seconds": "DOUBLE", "usd_per_day": "DOUBLE", "baseline_usd": "DOUBLE",
        "covered": "INTEGER", "cost_method": "VARCHAR", "tier": "VARCHAR",
        "live_bytes_per_day": "DOUBLE", "build_bytes_per_day": "DOUBLE",
        "baseline_live_bytes": "DOUBLE", "lake_compute_seconds_per_day": "DOUBLE",
        "stored_bytes": "DOUBLE", "queries_failing": "INTEGER", "queries_served_live": "INTEGER",
        "scan_ratio": "DOUBLE",},
    "option_queries": {
        "simulation": "VARCHAR", "option": "VARCHAR", "qid": "VARCHAR", "source": "VARCHAR",
        "count": "INTEGER", "before_ms": "DOUBLE", "predicted_ms": "DOUBLE", "low_ms": "DOUBLE",
        "high_ms": "DOUBLE", "answered_by": "VARCHAR", "table_name": "VARCHAR",
        "method": "VARCHAR", "covered": "BOOLEAN", "why_not": "VARCHAR", "bytes": "DOUBLE",
        "ran_on": "VARCHAR", "fails": "BOOLEAN",},
    "touches": {
        "origin": "VARCHAR", "qid": "VARCHAR", "kind": "VARCHAR", "name": "VARCHAR",},
}

# Written from eval.toml [performance] at every install: one row, overwritten.
# Its columns are record.SCHEMA's `price_card` after the bookkeeping ones
# (costmodel.PRICE_CARD), so the card has one definition.
import costmodel  # noqa: E402
PRICE_TYPES: dict[str, str] = {c: t.upper() for c, t, _ in costmodel.PRICE_CARD}

# The shapes older callers read, derived from the definitions above.
APPENDED: dict[str, tuple[tuple[str, ...], str, tuple[str, ...]]] = {
    t: (tuple(d["key"]), d["at"], tuple(d["columns"])) for t, d in TABLES.items()}
REBUILT: dict[str, tuple[str, ...]] = {t: tuple(c) for t, c in REBUILT_TYPES.items()}
PRICE_COLUMNS: tuple[str, ...] = tuple(PRICE_TYPES)
COLUMN_TYPES: dict[str, dict[str, str]] = {
    **{t: d["columns"] for t, d in TABLES.items()}, **REBUILT_TYPES, "price_card": PRICE_TYPES}

READ_PLACEHOLDER = __import__("re").compile(r"\{\{(read|actual):(\w+)\}\}")
ACTUAL = "actual"


def read_csv_sql(table: str) -> str:
    """DuckDB's read of one table's CSV with every column typed, as the
    models embed it: DuckDB never guesses a type."""
    cols = ", ".join(f"'{c}': '{t}'" for c, t in COLUMN_TYPES[table].items())
    return f"read_csv('data/{table}.csv', header = true, columns = {{{cols}}})"


USD_PLACEHOLDER = __import__("re").compile(r"\{\{usd:([^|}]+)\|([^|}]+)\|([^|}]+)\}\}")


def render(text: str) -> str:
    """A template model with each `{{read:<table>}}` replaced by its read, and
    each `{{usd:<ran_on>|<ms>|<bytes>}}` by the cost of one query: the
    pricing rule of costmodel.query_usd, as SQL."""
    import costmodel
    # Where a query ran, when the log does not say: an extract on the lake,
    # anything else (live, a rollup, a database copy) on the warehouse. Whether
    # a table answered says nothing about where that table lives
    # (rules.ran_on is the same rule in Python). A row stored before the
    # rename spells the lake rules.LEGACY_LAKE, and reads as rules.LAKE.
    text = text.replace("{{ran_on}}", (
        f"coalesce(nullif(case when engine = '{rules.LEGACY_LAKE}' then '{rules.LAKE}' else engine end, ''), "
        f"case when served_by = 'extract' then '{rules.LAKE}' else '{rules.WAREHOUSE}' end)"))
    text = USD_PLACEHOLDER.sub(
        lambda m: costmodel.query_usd_sql(*(g.strip() for g in m.groups())), text)
    def one(m: Any) -> str:
        how, table = m.groups()
        if table not in COLUMN_TYPES:
            raise SystemExit(f"Invalid template: {{{{{how}:{table}}}}} names no table. "
                             f"Expected one of {', '.join(sorted(COLUMN_TYPES))}")
        if how == "read":
            return read_csv_sql(table)
        if "scenario" not in COLUMN_TYPES[table]:
            raise SystemExit(f"Invalid template: {{{{actual:{table}}}}}: {table} has no scenario "
                             f"column. Fix: read it with {{{{read:{table}}}}}")
        # What happened, without any simulation's predicted rows. A row stored
        # before tables had a scenario is what happened.
        return (f"(select * from {read_csv_sql(table)} "
                f"where coalesce(nullif(scenario, ''), '{ACTUAL}') = '{ACTUAL}')")
    return READ_PLACEHOLDER.sub(one, text)



def metric_version(run_meta: dict[str, Any]) -> str | None:
    """Which quality metric a run's verdicts are: its judge and rubric. A
    production judgment and an eval run judged the same way get the same
    string, so a prediction is checked only against verdicts of its kind."""
    judge, rubric = run_meta.get("judgeVersion"), (run_meta.get("rubricSha") or "")[:12]
    return ":".join(str(x) for x in (judge, rubric) if x) or None


# Columns a release of these skills named after one host, and their names
# now: upgrade() carries a stored value across.
RENAMED_COLUMNS = {f"credible_{c}": f"lake_{c}" for c in (
    "usd_per_compute_hour", "usd_per_gb_month", "free_compute_hours_per_month", "free_storage_gb")}


def upgrade(path: pathlib.Path, cols: tuple[str, ...]) -> None:
    """Bring an existing CSV's header up to the table's columns.

    A table that gained columns keeps every stored row, with the new columns
    empty: the file is rewritten once under the new header. Without this a
    row appended under an older header lands its values in the wrong columns.
    A column in RENAMED_COLUMNS moves to its new name. Any other column that
    was dropped or renamed is refused: the stored values would have nowhere
    to go."""
    if not path.is_file():
        return
    with path.open(newline="", encoding="utf-8") as f:
        have = tuple(next(csv.reader(f), []))
    if have == tuple(cols):
        return
    renamed = {c: RENAMED_COLUMNS[c] for c in have if RENAMED_COLUMNS.get(c) in cols}
    gone = [c for c in have if c not in cols and c not in renamed]
    if gone:
        raise SystemExit(f"Invalid {path.name}: it holds column(s) {', '.join(gone)} the table no "
                         f"longer defines (expected {', '.join(cols)}). Fix: move the file aside, "
                         f"or map those columns to the new names by hand")
    rows = [{renamed.get(k, k): v for k, v in r.items()} for r in read(path)]
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(cols))
        w.writeheader()
        w.writerows(rows)


def append(path: pathlib.Path, cols: tuple[str, ...], rows: list[dict[str, Any]]) -> None:
    """Add rows to a table's CSV, writing the header when the file is new and
    upgrading it when the table has gained columns since."""
    path.parent.mkdir(parents=True, exist_ok=True)
    upgrade(path, cols)
    fresh = not path.is_file()
    if not rows and not fresh:
        return
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(cols))
        if fresh:
            w.writeheader()
        w.writerows(rows)


def read_actual(path: pathlib.Path) -> list[dict[str, str]]:
    """A table's rows of what happened, without simulated ones: every reader
    of production history uses this, so a forecast never counts as traffic."""
    return [r for r in read(path) if (r.get("scenario") or ACTUAL) == ACTUAL]


def read(path: pathlib.Path) -> list[dict[str, str]]:
    if not path.is_file():
        return []
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def install(package: pathlib.Path, prices: dict[str, Any]) -> pathlib.Path:
    """Lay the package down: the template's models, apps and publisher.json,
    refreshed each time; a header-only CSV for every table not yet written, so
    both models compile before their first row; the price card. Rows already
    in `data/` are never touched. Returns the data directory."""
    for src in TEMPLATE.rglob("*"):
        if src.is_file() and "__pycache__" not in src.parts:
            dst = package / src.relative_to(TEMPLATE)
            # Template models and manifests end in `.tmpl`, so the package that
            # ships them neither compiles their placeholders nor is read as
            # several packages by git-backed publishing.
            if dst.name.endswith(".tmpl"):
                dst = dst.with_name(dst.name[:-len(".tmpl")])
            dst.parent.mkdir(parents=True, exist_ok=True)
            if src.name.endswith(".malloy.tmpl"):
                dst.write_text(render(src.read_text()))
            else:
                dst.write_bytes(src.read_bytes())
    data = package / "data"
    for table, (_, _, cols) in APPENDED.items():
        append(data / f"{table}.csv", cols, [])
    for table, cols in REBUILT.items():
        append(data / f"{table}.csv", cols, [])
    # The billing mode as the simulator resolves it, so the model prices by
    # the same mode without inferring it again.
    card = costmodel.price_card(prices.get)
    # Two sets of one package (a quality set and a speed set) share this
    # package. A set that prices nothing leaves the card another set wrote,
    # under the card's current columns.
    if not any(v not in (None, "") for v in card.values()) and (data / "price_card.csv").is_file():
        upgrade(data / "price_card.csv", PRICE_COLUMNS)
        return data
    with (data / "price_card.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(PRICE_COLUMNS))
        w.writeheader()
        w.writerow(card)
    return data


def install_for(cfg: Any) -> pathlib.Path:
    """install() at the set's optimization package, with its prices."""
    def get(c: str) -> Any:
        try:
            return cfg.get("performance", c)
        except KeyError:  # a calibrated value (build_factor) is no eval.toml key
            return None
    return install(cfg.optimization_dir(), {c: get(c) for c in PRICE_COLUMNS})
