#!/usr/bin/env python3
"""What a day of queries and builds costs on each kind of warehouse, and how
long a query a table answers will take. Stdlib only; read by simulate.py.

Warehouses bill four ways (`[performance] warehouse_billing`):

- `bytes`: per byte scanned, each query billed at least `min_bytes_per_query`
  (BigQuery on demand: $6.25/TiB, 10 MB minimum). A result the cache answers
  is free.
- `time`: per second a query runs (BigQuery editions slots, MotherDuck Pulse).
- `uptime`: per second the warehouse is running, not per query (Snowflake,
  Databricks SQL). Each resume bills at least `min_resume_seconds` and the
  warehouse stays up `auto_suspend_seconds` after its last query, so one
  query in an idle stretch costs minutes, and ten queries in the same minute
  cost about the same. The day's timeline is not in a replay, so queries are
  spread evenly over `active_hours_per_day`; an always-on warehouse is
  `active_hours_per_day = 24` with a long suspend, and saves nothing.
- `fixed`: a database you pay for whether it runs or not (Postgres, MySQL,
  SQL Server, self-hosted Trino). A query costs nothing extra; its time is
  load on that database, reported in ms, not dollars.

Credible bills compute while it answers from or writes a table it stores
(`credible_usd_per_compute_hour`, per second), and storage by the GB-month.
A query the warehouse answers costs nothing on Credible.

The read forecast (`read_forecast`) is measured, not modeled, wherever it
can be: see reference/optimization-loop.md, "Forecasting a table's speed".
"""
from __future__ import annotations

from typing import Any

BILLINGS = ("bytes", "time", "uptime", "fixed")
DAY_S = 86_400


def billing(obj: dict[str, Any]) -> str | None:
    """How the source warehouse bills, from `warehouse_billing`, else from
    which price is set: `usd_per_tb_scanned` is bytes, `usd_per_compute_hour`
    time. None when nothing is priced."""
    b = obj.get("warehouse_billing")
    if b:
        if b not in BILLINGS:
            raise SystemExit(f"Invalid eval.toml on 'performance.warehouse_billing': expected one "
                             f"of {', '.join(BILLINGS)}, got {b!r}. Fix: warehouse_billing = \"bytes\"")
        return b
    if obj.get("usd_per_tb_scanned"):
        return "bytes"
    if obj.get("usd_per_compute_hour"):
        return "time"
    return None


def cache_rate(row: dict[str, Any], obj: dict[str, Any]) -> float:
    """The share of this query's runs a warehouse result cache answers, from
    `cache_hit_rate = { <tag> = <fraction> }`: the highest rate among its
    tags, 0 when none is set. A cached run is free and takes `cache_ms`."""
    rates = obj.get("cache_hit_rate") or {}
    return max((rates[t] for t in row.get("tags") or [] if t in rates), default=0.0)


def warehouse_usd(obj: dict[str, Any], live: list[dict[str, Any]],
                  builds: list[dict[str, Any]], per_day: float) -> tuple[float | None, str]:
    """The source warehouse's dollars a day, and how they were worked out.

    `live`: one entry per query the warehouse answers, each with `count` (runs
    a day), `ms` (one uncached run), `bytes` (scanned by one run) and `cache`
    (share of runs the result cache answers). `builds`: one per table built
    there or read from there, each with `ms` and `bytes` for one build;
    `per_day` builds a day."""
    b = billing(obj)
    if b is None:
        return None, "no warehouse price set"
    if b == "fixed":
        return 0.0, "fixed-cost database: a query costs nothing extra"
    if b == "bytes":
        floor = obj.get("min_bytes_per_query") or 10e6
        scanned = sum(max(q["bytes"] or 0, floor) * q["count"] * (1 - q["cache"]) for q in live)
        scanned += sum(max(t["bytes"] or 0, floor) for t in builds) * per_day
        return scanned / 1e12 * obj["usd_per_tb_scanned"], (
            f"bytes scanned at ${obj['usd_per_tb_scanned']:g}/TB, at least {floor / 1e6:g} MB a query, "
            f"cached runs free")
    rate = obj.get("usd_per_compute_hour")
    if not rate:
        return None, f"warehouse_billing is {b} but usd_per_compute_hour is not set"
    run_ms = sum(q["ms"] * q["count"] * (1 - q["cache"]) for q in live)
    build_ms = sum(t["ms"] or 0 for t in builds) * per_day
    if b == "time":
        return (run_ms + build_ms) / 3.6e6 * rate, f"seconds queries and builds run at ${rate:g}/hour"
    # uptime
    suspend = obj.get("auto_suspend_seconds") or 600.0
    minimum = obj.get("min_resume_seconds") or 60.0
    hours = obj.get("active_hours_per_day") or 10.0
    window = hours * 3600
    runs = sum(q["count"] * (1 - q["cache"]) for q in live)
    up = 0.0
    if runs:
        each = run_ms / 1000 / runs
        gap = window / runs
        # Queries further apart than the suspend each wake the warehouse;
        # closer together, it stays up through the whole window.
        up = runs * max(each + suspend, minimum) if gap >= suspend else min(window + suspend, DAY_S)
    up += sum(max((t["ms"] or 0) / 1000 + suspend, minimum) for t in builds) * per_day
    return up / 3600 * rate, (f"hours the warehouse runs at ${rate:g}/hour: {runs:g} runs a day over "
                              f"{hours:g} h, suspending {suspend:g} s after the last, at least "
                              f"{minimum:g} s a resume")


def credible_usd(obj: dict[str, Any], read_ms: float, write_ms: float,
                 stored_bytes: float) -> tuple[float, float]:
    """(compute, storage) dollars a day on Credible: reads and build writes at
    `credible_usd_per_compute_hour`, stored bytes at `credible_usd_per_gb_month`.
    A monthly free allowance (`credible_free_compute_hours_per_month`,
    `credible_free_storage_gb`) comes off first, spread over 30 days; it is
    the organization's, so leave it unset unless this package is all it runs."""
    rate = obj.get("credible_usd_per_compute_hour") or 0.0
    hours = (read_ms + write_ms) / 3.6e6
    hours = max(0.0, hours - (obj.get("credible_free_compute_hours_per_month") or 0) / 30)
    gb = max(0.0, stored_bytes / 1e9 - (obj.get("credible_free_storage_gb") or 0))
    return hours * rate, gb * (obj.get("credible_usd_per_gb_month") or 0.0) / 30


# ------------------------------------------------------------------ read forecast

SMALL_TABLE_ROWS = 1_000_000


def read_forecast(table: dict[str, Any], row: dict[str, Any],
                  obj: dict[str, Any]) -> dict[str, Any]:
    """How long `row`'s query takes when `table` answers it: `ms`, a `low`-`high`
    band, and the `method`, best first:

    1. `measured`: a replay of this table, built, timed this query
       (`obj["measured"][qid]`: its warm and median times).
    2. `small table`: the table holds at most `small_table_rows` rows (known
       or counted). Measured on Credible dev, such tables answer in tens of ms
       to about 150 ms whatever the query: `table_read_ms`, inside
       `table_read_band`.
    3. `unmeasured large table`: anything else. A large table's read time
       turns on its layout and the query's work (a distinct count over
       millions of rows took 18-29 s where the same table answered a
       filtered query in 0.3 s), which no fit of logical features predicted
       within 4x. So the forecast is the live time, no gain, with a band from
       the small-table time to 30 times live: build it on a draft and measure.
    """
    m = (obj.get("measured") or {}).get(row.get("qid"))
    if m and measured_here(m, table):
        return {"ms": m["warm_ms"], "low": m["warm_ms"], "high": max(m["warm_ms"], m.get("median_ms") or 0),
                "method": "measured"}
    rows = table.get("rows")
    small = obj.get("small_table_rows") or SMALL_TABLE_ROWS
    base = obj["table_read_ms"]
    lo, hi = obj.get("table_read_band") or (base / 3, base * 3)
    if rows is not None and rows <= small:
        return {"ms": base, "low": lo, "high": hi, "method": f"small table ({rows:,.0f} rows)"}
    if rows is None and table.get("kind") == "rollup":
        # A rollup is usually small, but count it (simulate --count-rows):
        # one at a fine grain can be as large as its source.
        return {"ms": base, "low": lo, "high": hi * 3,
                "method": "rollup, rows not counted: assumed small"}
    # "Today" includes the runs the warehouse's cache answers, so no gain is
    # today's time, not the uncached one.
    live = row.get("today_ms", row["median_ms"])
    return {"ms": live, "low": min(lo, live), "high": live * 30,
            "method": "unmeasured large table: no gain assumed until a build is measured"
                      + ("" if rows is not None else " (rows unknown)")}


def measured_here(m: dict[str, Any], table: dict[str, Any]) -> bool:
    """Was measurement `m` taken on `table`? The same kind of table, and for
    anything but a stored copy (one a source), the same table: a rollup's
    time says nothing about another grain's."""
    if m.get("kind") and m["kind"] != table.get("kind"):
        return False
    if table.get("tableId") or m.get("kind") != "materialized":
        return bool(table.get("tableId")) and m.get("table") == table["tableId"]
    return True


def measured_reads(replay_rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """What a replay of built tables measured, per query a table answered:
    the warm (fastest) call and the median, and the table that answered."""
    out = {}
    for r in replay_rows:
        sb = r.get("served_by") or {}
        if sb.get("kind") in ("live", None) or r.get("min_ms") is None:
            continue
        out[r["qid"]] = {"warm_ms": r["min_ms"], "median_ms": r.get("median_ms"),
                         "table": sb.get("tableId"), "kind": sb.get("kind")}
    return out


# ------------------------------------------------------------------ budget

BUDGET_STEPS = (1.0, 1.1, 1.5)


def within_budget(usd: float | None, obj: dict[str, Any], baseline_usd: float | None) -> str | None:
    """Why `usd` a day breaks the budget, or None. The budget is a share of
    today's all-live cost (`max_cost_vs_baseline`, 1.1 is 110%) and/or a
    dollar cap (`max_usd_per_day`)."""
    if usd is None:
        return None
    cap = obj.get("max_usd_per_day")
    if cap and usd > cap:
        return f"costs ${usd:.4g} a day, over max_usd_per_day ${cap:g}"
    share = obj.get("max_cost_vs_baseline")
    if share and baseline_usd is not None and usd > baseline_usd * share + 1e-9:
        return (f"costs ${usd:.4g} a day, over {share:.0%} of today's ${baseline_usd:.4g} "
                f"(max_cost_vs_baseline)")
    return None



def unmeasured_large(table: dict[str, Any], rows: list[dict[str, Any]], obj: dict[str, Any]) -> bool:
    """Would every query this table answers be forecast without a measurement
    of a large table? Such a table is shown as an option but never chosen by
    the search: its read time is a guess with a band up to 30 times live."""
    small = obj.get("small_table_rows") or SMALL_TABLE_ROWS
    if table.get("kind") == "rollup" and (table.get("rows") is None or table["rows"] <= small):
        return False
    if table.get("rows") is not None and table["rows"] <= small:
        return False
    measured = obj.get("measured") or {}
    return not any(measured_here(measured[r["qid"]], table) for r in rows if r.get("qid") in measured)
