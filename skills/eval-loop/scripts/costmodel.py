#!/usr/bin/env python3
"""What a day of queries and builds costs on each kind of warehouse, and how
long a query a table answers will take. Stdlib only; read by simulate.py.

Warehouses bill four ways (`[performance] warehouse_billing`):

- `bytes`: per byte scanned, each query billed at least `min_bytes_per_query`
  (BigQuery on demand: `usd_per_tib_scanned = 6.25`, per TiB of 2^40 bytes,
  10 MiB minimum). A result the cache answers (0 bytes) is free.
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


TIB = 2 ** 40
MIB = 2 ** 20
MIN_BYTES = 10 * MIB    # BigQuery bills at least 10 MiB a query


def per_byte(obj: dict[str, Any]) -> float | None:
    """Dollars per byte scanned: `usd_per_tib_scanned` (BigQuery's unit) or
    `usd_per_tb_scanned` (per 10^12 bytes). None when neither is set."""
    if obj.get("usd_per_tib_scanned") and obj.get("usd_per_tb_scanned"):
        raise SystemExit("Invalid eval.toml on 'performance': both usd_per_tib_scanned and "
                         "usd_per_tb_scanned are set; expected one. Fix: keep usd_per_tib_scanned "
                         "(BigQuery's unit) and delete usd_per_tb_scanned")
    if obj.get("usd_per_tib_scanned"):
        return obj["usd_per_tib_scanned"] / TIB
    if obj.get("usd_per_tb_scanned"):
        return obj["usd_per_tb_scanned"] / 1e12
    return None


def billing(obj: dict[str, Any]) -> str | None:
    """How the source warehouse bills, from `warehouse_billing`, else from
    which price is set: a per-byte price is bytes, `usd_per_compute_hour`
    time. None when nothing is priced."""
    b = obj.get("warehouse_billing")
    if b:
        if b not in BILLINGS:
            raise SystemExit(f"Invalid eval.toml on 'performance.warehouse_billing': expected one "
                             f"of {', '.join(BILLINGS)}, got {b!r}. Fix: warehouse_billing = \"bytes\"")
        return b
    if per_byte(obj) is not None:
        return "bytes"
    if obj.get("usd_per_compute_hour"):
        return "time"
    return None


def billed_bytes(scanned: float | None, obj: dict[str, Any]) -> float | None:
    """The bytes a warehouse bills for one query: none when it scanned none
    (the result cache answered it), else at least the per-query minimum when
    the warehouse bills by bytes. Unreported (None) stays unknown."""
    if scanned is None or scanned == 0:
        return scanned
    if billing(obj) != "bytes":
        return scanned
    return max(scanned, obj.get("min_bytes_per_query") or MIN_BYTES)


def scan_usd(scanned: float | None, obj: dict[str, Any]) -> float | None:
    """What one query's scan costs on a warehouse billed by bytes: nothing
    when it scanned nothing (the result cache answered it), else at least the
    minimum. Unreported bytes (None) cost unknown, not nothing. The history
    model prices each logged query by the same rule (query_usd_sql)."""
    billed = billed_bytes(scanned, {**obj, "warehouse_billing": "bytes"})
    return None if billed is None else billed * (per_byte(obj) or 0.0)


def query_usd_sql(ran_on: str, ms: str, scanned: str, p: str = "p") -> str:
    """query_usd as a DuckDB SQL expression over a price card row aliased
    `p`, for the history model: the same rule and constants, so a metric the
    model shows and one the simulator forecasts are priced alike."""
    per = (f"coalesce({p}.usd_per_tib_scanned / {TIB}.0, {p}.usd_per_tb_scanned / 1e12)")
    # install() writes the billing mode billing() resolves into the price
    # card, so the SQL never infers it a second way.
    billing = f"{p}.warehouse_billing"
    scan = (f"(case when {scanned} is null then null when {scanned} = 0 then 0.0 "
            f"else greatest({scanned}, coalesce({p}.min_bytes_per_query, {MIN_BYTES})) * {per} end)")
    return (f"(case when {ran_on} = 'credible' "
            f"then coalesce({ms}, 0) / 3600000.0 * coalesce({p}.credible_usd_per_compute_hour, 0) "
            f"when {billing} = 'bytes' then {scan} "
            f"when {billing} = 'time' then coalesce({ms}, 0) / 3600000.0 * {p}.usd_per_compute_hour "
            f"when {billing} = 'fixed' then 0.0 end)")


def query_usd(ran_on: str, ms: float | None, scanned: float | None,
              obj: dict[str, Any]) -> float | None:
    """What one query cost where it ran: on Credible, compute time at
    Credible's rate; on the warehouse, its scan, its time, or nothing on a
    fixed-cost database. None on a warehouse billed by uptime, where one
    query has no cost of its own (see warehouse_usd)."""
    if ran_on == "credible":
        return (ms or 0) / 3.6e6 * (obj.get("credible_usd_per_compute_hour") or 0.0)
    b = billing(obj)
    if b == "bytes":
        return scan_usd(scanned, obj)
    if b == "time":
        return (ms or 0) / 3.6e6 * (obj.get("usd_per_compute_hour") or 0.0)
    if b == "fixed":
        return 0.0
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
        unit = (f"${obj['usd_per_tib_scanned']:g}/TiB" if obj.get("usd_per_tib_scanned")
                else f"${obj['usd_per_tb_scanned']:g}/TB")
        unpriced = (sum(1 for q in live if q["bytes"] is None),
                    sum(1 for t in builds if t["bytes"] is None))
        if any(unpriced):
            # A null is "not reported" (a proxy to a host reports no bytes),
            # never 0: a bill by bytes missing some of them is not known.
            return None, (f"billed by bytes at {unit}, and {unpriced[0]} queries and {unpriced[1]} "
                          f"builds report no bytes, so the cost is not known")
        usd = sum((scan_usd(q["bytes"], obj) or 0.0) * q["count"] * (1 - q["cache"]) for q in live)
        usd += sum((scan_usd(t["bytes"], obj) or 0.0) for t in builds) * per_day
        floor = obj.get("min_bytes_per_query") or MIN_BYTES
        return usd, f"bytes scanned at {unit}, at least {floor / MIB:g} MiB a query, cached runs free"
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
# How fast a host reads a stored copy of a source, in rows a second, warm.
# Scan: a stored copy of 45 million rows (FeederWatch, November 2026)
# answered a plain aggregate in 0.2 to 0.7 s, so 45 million rows in 0.7 s,
# rounded down; a table of 302,560 rows is too small to measure it again.
# Distinct: on a stored copy of 302,560 rows (FeederWatch, 2026-12-03) a
# distinct count took 42 to 69 ms warm (336 to 448 ms on its first read), so
# 5 million rows a second is a conservative lower bound. The older figure,
# 220,000, came from distinct counts over 4 million rows or more that took
# 18 to 29 s. `[performance] stored_scan_rows_per_second` and
# `stored_distinct_rows_per_second` replace these once a build is measured.
# The first read after a build is slower (about 300 ms on that table: 134 ms
# for a count, 504 ms for a group-by with an average). The forecast is of a
# warm read, `table_read_ms` (40), since a table refreshed daily is read warm
# by every query but the first; the first read is not modelled.
STORED_SCAN_ROWS_PER_SECOND = 64_000_000
STORED_DISTINCT_ROWS_PER_SECOND = 5_000_000
# A fit of a large table's read time on its size missed by this factor when
# each measured query was held out, so the estimate's band is this wide.
STORED_READ_ERROR = 4.0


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
    3. `stored copy, from its size`: a stored copy of a source (not a
       rollup) whose rows are known. Publisher cannot simulate this read: its
       dry run says whether the table would build and serve, and how large it
       would be, never how long a query on it takes. So the time is the
       table's rows over a measured read speed (`stored_read_ms`), with a band
       of 4 times either way, the error that estimate had when it was checked.
    4. `unmeasured large table`: anything else (a large rollup, a rollup
       whose count failed, or a stored copy whose rows nobody counted). The forecast is the live time, no
       gain, with a band from the small-table time to 30 times live: count
       its rows (`simulate --count-rows`), or build it and measure.
    """
    m = next((m for m in measurements(obj, row) if measured_here(m, table)), None)
    if m:
        return {"ms": m["warm_ms"], "low": m["warm_ms"], "high": max(m["warm_ms"], m.get("median_ms") or 0),
                "method": "measured" + (f" in {m['run']}" if m.get("run") else "")}
    rows = table.get("rows")
    small = obj.get("small_table_rows") or SMALL_TABLE_ROWS
    base = obj["table_read_ms"]
    lo, hi = obj.get("table_read_band") or (base / 3, base * 3)
    if rows is not None and rows <= small:
        return {"ms": base, "low": lo, "high": hi, "method": f"small table ({rows:,.0f} rows)"}
    if rows is None and table.get("kind") == "rollup" and not table.get("rows_count_failed"):
        # A rollup is usually small, but count it (simulate --count-rows):
        # one at a fine grain can be as large as its source.
        return {"ms": base, "low": lo, "high": hi * 3,
                "method": "rollup, rows not counted: assumed small"}
    est = stored_read_ms(table, row, obj)
    if est is not None:
        ms, how = est
        return {"ms": ms, "low": min(ms, max(lo, ms / STORED_READ_ERROR)), "high": ms * STORED_READ_ERROR,
                "method": how}
    # "Today" includes the runs the warehouse's cache answers, so no gain is
    # today's time, not the uncached one.
    live = row.get("today_ms", row["median_ms"])
    return {"ms": live, "low": min(lo, live), "high": live * 30,
            "method": "unmeasured large table: no gain assumed until a build is measured"
                      + ("" if rows is not None else " (rows unknown: the count failed)"
                         if table.get("rows_count_failed") else " (rows unknown)")}


def stored_read_ms(table: dict[str, Any], row: dict[str, Any],
                   obj: dict[str, Any]) -> tuple[float, str] | None:
    """About how long `row`'s query takes on a stored copy of its source, from
    the copy's size and a measured read speed, and how that was worked out.
    None when the table is not a stored copy or its rows are not known.

    The copy holds the source's rows, so the query reads at most all of them:
    rows over `stored_scan_rows_per_second`, or over
    `stored_distinct_rows_per_second` when the query counts distinct values
    (`row["distinct_count"]`), which Credible dev measured far slower. Added
    to `table_read_ms`, the time any table read takes."""
    if table.get("kind") != "materialized" or table.get("rows") is None:
        return None
    distinct = bool(row.get("distinct_count"))
    key = "stored_distinct_rows_per_second" if distinct else "stored_scan_rows_per_second"
    speed = obj.get(key) or (STORED_DISTINCT_ROWS_PER_SECOND if distinct else STORED_SCAN_ROWS_PER_SECOND)
    ms = round(obj["table_read_ms"] + table["rows"] / speed * 1000, 1)
    return ms, (f"stored copy, from its size: {table['rows']:,.0f} rows at {speed:,.0f} rows a second"
                + (" (a distinct count)" if distinct else "")
                + (f", {key} in eval.toml" if obj.get(key) else ", measured on Credible dev"))


def measurements(obj: dict[str, Any], row: dict[str, Any]) -> list[dict[str, Any]]:
    """Every measurement of this query in a replay of built tables, newest
    replay first: the same query id and, where both say, the same text."""
    got = (obj.get("measured") or {}).get(row.get("qid")) or []
    got = got if isinstance(got, list) else [got]
    return [m for m in got if not (m.get("query") and row.get("query")) or m["query"] == row["query"]]


def measured_here(m: dict[str, Any], table: dict[str, Any]) -> bool:
    """Was measurement `m` taken on `table`? The same kind of table on the
    same source, and for anything but a stored copy (one a source), the same
    table: a rollup's time says nothing about another grain's."""
    if m.get("kind") and m["kind"] != table.get("kind"):
        return False
    if m.get("source") and table.get("source") and m["source"] != table["source"]:
        return False
    if table.get("tableId") or m.get("kind") != "materialized":
        return bool(table.get("tableId")) and m.get("table") == table["tableId"]
    return True


def measured_reads(replay_rows: list[dict[str, Any]], run: str | None = None) -> dict[str, dict[str, Any]]:
    """What a replay of built tables measured, per query a table answered:
    the warm (fastest) call and the median, the table that answered and its
    source, the query's text, and the replay (`run`)."""
    out = {}
    for r in replay_rows:
        sb = r.get("served_by") or {}
        if sb.get("kind") in ("live", None) or r.get("min_ms") is None:
            continue
        out[r["qid"]] = {"warm_ms": r["min_ms"], "median_ms": r.get("median_ms"),
                         "table": sb.get("tableId"), "kind": sb.get("kind"),
                         "source": r.get("source") or (r.get("shape") or {}).get("sourceName"),
                         "query": r.get("query"), "run": run}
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
    """Would every query this table answers be forecast with nothing to go
    on: a large rollup, or a stored copy whose rows are not known, that no
    replay measured? Such a table is shown as an option but never chosen by
    the search: its read time is a guess with a band up to 30 times live."""
    small = obj.get("small_table_rows") or SMALL_TABLE_ROWS
    if table.get("kind") == "rollup" and table.get("rows") is None and not table.get("rows_count_failed"):
        return False
    if table.get("rows") is not None and table["rows"] <= small:
        return False
    if table.get("kind") == "materialized" and table.get("rows") is not None:
        return False    # forecast from its size and a measured read speed
    return not any(measured_here(m, table) for r in rows for m in measurements(obj, r))
