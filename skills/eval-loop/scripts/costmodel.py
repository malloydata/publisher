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

A managed lake (a host's DuckLake, where an extract lives) bills compute
while it answers from or writes a table it stores (`lake_usd_per_compute_hour`,
per second), and storage by the GB-month. A query the warehouse answers costs
nothing in the lake.

The read forecast (`read_forecast`) is measured, not modeled, wherever it
can be: see reference/optimization-loop.md, "Forecasting a table's speed".
"""
from __future__ import annotations

from typing import Any

import rules

BILLINGS = ("bytes", "time", "uptime", "fixed")
DAY_S = 86_400

# The price card: every `[performance]` input that prices a query, a build or
# a stored byte, or bounds an option, as (column, type, allowed values). It is
# the price card columns of record.py's `workflow` row, and the local
# optimization package's price_card.csv; reference/latency-data.md gives each
# its unit and what null means.
PRICE_CARD: tuple[tuple[str, str, tuple[str, ...] | None], ...] = (
    ("warehouse_billing", "varchar", (*BILLINGS, "")),
    ("usd_per_tib_scanned", "double", None), ("usd_per_tb_scanned", "double", None),
    ("min_bytes_per_query", "double", None), ("usd_per_compute_hour", "double", None),
    ("auto_suspend_seconds", "double", None), ("min_resume_seconds", "double", None),
    ("active_hours_per_day", "double", None), ("usd_per_gb_month", "double", None),
    ("lake_usd_per_compute_hour", "double", None), ("lake_usd_per_gb_month", "double", None),
    ("lake_free_compute_hours_per_month", "double", None), ("lake_free_storage_gb", "double", None),
    ("table_read_ms", "double", None), ("stored_scan_rows_per_second", "double", None),
    ("stored_distinct_rows_per_second", "double", None), ("build_factor", "double", None),
    ("max_query_ms", "double", None), ("max_staleness_hours", "double", None),
    # Whether any warehouse price came from LIST_PRICES (`list_price`) or
    # all from the set (`price_card`), and which ones did (with_list_prices).
    ("price_basis", "varchar", ("price_card", "list_price", "")), ("list_priced", "varchar", None))
PRICE_COLUMNS = tuple(c for c, _, _ in PRICE_CARD)


def price_card(get: Any) -> dict[str, Any]:
    """The card from a `[performance]` reader (`get(key)`), with the billing
    mode billing() resolves, so no reader infers it a second way."""
    card = {c: get(c) for c in PRICE_COLUMNS}
    card["warehouse_billing"] = billing(card)
    return card


TIB = 2 ** 40
MIB = 2 ** 20
MIN_BYTES = 10 * MIB    # BigQuery bills at least 10 MiB a query

# What a target with no price card is priced at: BigQuery on demand's public
# list prices (https://cloud.google.com/bigquery/pricing, checked 2026-12-06):
# $6.25 per TiB scanned, at least 10 MiB a query, and active storage at $0.02
# per GiB a month, here per 10^9 bytes. The history model labels a row priced
# this way `list_price`. A card a run stored replaces all of it, and a price
# that card leaves unset stays unknown.
LIST_PRICES: dict[str, Any] = {"warehouse_billing": "bytes", "usd_per_tib_scanned": 6.25,
                               "min_bytes_per_query": MIN_BYTES, "usd_per_gb_month": 0.02 / 1.073741824}
PRICE_BASES = ("price_card", "list_price")
# The connection dialects LIST_PRICES is the list price of. A source on any
# other (DuckDB on local files, Postgres) has no public price per byte: priced
# at BigQuery's, a DuckDB forecast showed dollars nobody pays.
LIST_PRICE_DIALECTS = ("bigquery",)
DIALECT_NAMES = {"duckdb": "DuckDB", "motherduck": "MotherDuck", "ducklake": "DuckLake",
                 "postgres": "Postgres", "mysql": "MySQL", "snowflake": "Snowflake",
                 "trino": "Trino", "presto": "Presto", "databricks": "Databricks",
                 "sqlserver": "SQL Server", "bigquery": "BigQuery"}


def not_priced_note(dialects: set[str | None] | None) -> str | None:
    """Why the warehouse is not priced at list prices: a connection the model
    reads is of a type nobody could read, or every type is known and none is
    one LIST_PRICES knows. None when the list applies. An unknown type is
    never assumed to be BigQuery: its bytes are reported, not dollars."""
    if not dialects or None in dialects:
        return "not priced (no publisher.config.json found names the type of every connection the model reads)"
    if any(d in LIST_PRICE_DIALECTS for d in dialects):
        return None
    names = ", ".join(DIALECT_NAMES.get(d, d) for d in sorted(dialects))
    return f"not priced ({names}: no list price)"


def with_list_prices(obj: dict[str, Any], dialects: set[str | None] | None = None) -> dict[str, Any]:
    """`obj` with every warehouse price it leaves unset taken from
    LIST_PRICES: billing by bytes when nothing says how the warehouse bills,
    then, on a warehouse billed by bytes, the per-byte price, the per-query
    minimum and the storage price. The list is BigQuery's, so a warehouse
    billed by time or a fixed fee gets none of it, and neither does a model
    whose connections' `dialects` are not known, or none is BigQuery: its
    unset prices stay unset, its dollars null, and `not_priced` says why
    (not_priced_note). A price the
    set gives wins. The lake's prices have no public list: an unset one stays
    unknown. `price_basis` is `list_price` when any price came from the list,
    and `list_priced` names those prices."""
    out, used = dict(obj), []
    note = not_priced_note(dialects)
    if note:
        given = any(obj.get(c) is not None for c in ("warehouse_billing", "usd_per_tib_scanned",
                                                      "usd_per_tb_scanned", "usd_per_compute_hour",
                                                      "usd_per_gb_month"))
        out["not_priced"] = None if given else note
        out["price_basis"] = "price_card" if given else None
        out["list_priced"] = None
        return out
    b = billing(obj)
    if b is None:
        out["warehouse_billing"], b = LIST_PRICES["warehouse_billing"], LIST_PRICES["warehouse_billing"]
        used.append("warehouse_billing")
    if b == "bytes":
        if per_byte(obj) is None:
            out["usd_per_tib_scanned"] = LIST_PRICES["usd_per_tib_scanned"]
            used.append("usd_per_tib_scanned")
        if obj.get("min_bytes_per_query") is None:
            out["min_bytes_per_query"] = LIST_PRICES["min_bytes_per_query"]
            used.append("min_bytes_per_query")
        if obj.get("usd_per_gb_month") is None:
            out["usd_per_gb_month"] = LIST_PRICES["usd_per_gb_month"]
            used.append("usd_per_gb_month")
    out["price_basis"] = "list_price" if used else "price_card"
    out["list_priced"] = ",".join(used) or None
    return out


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
    if billed == 0:
        return 0.0
    price = per_byte(obj)
    return None if billed is None or price is None else billed * price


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
    return (f"(case when {ran_on} = '{rules.LAKE}' "
            f"then {ms} / 3600000.0 * {p}.lake_usd_per_compute_hour "
            f"when {billing} = 'bytes' then {scan} "
            f"when {billing} = 'time' then {ms} / 3600000.0 * {p}.usd_per_compute_hour "
            f"when {billing} = 'fixed' then 0.0 end)")


def query_usd(ran_on: str, ms: float | None, scanned: float | None,
              obj: dict[str, Any]) -> float | None:
    """What one query cost where it ran: in the lake, compute time at the
    lake's rate; on the warehouse, its scan, its time, or nothing on a
    fixed-cost database. None on a warehouse billed by uptime, where one
    query has no cost of its own (see warehouse_usd), and None when its time
    or the rate it needs is unknown: never $0."""
    if ran_on == rules.LAKE:
        rate = obj.get("lake_usd_per_compute_hour")
        return None if rate is None or ms is None else ms / 3.6e6 * rate
    b = billing(obj)
    if b == "bytes":
        return scan_usd(scanned, obj)
    if b == "time":
        rate = obj.get("usd_per_compute_hour")
        return None if rate is None or ms is None else ms / 3.6e6 * rate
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
    `per_day` builds a day, unless a build says its own `per_day` (each
    table refreshes as its domain's freshness needs)."""
    every = lambda t: t.get("per_day") or per_day  # noqa: E731
    b = billing(obj)
    if b is None:
        return None, obj.get("not_priced") or "no warehouse price set"
    if b == "fixed":
        return 0.0, "fixed-cost database: a query costs nothing extra"
    if b == "bytes" and per_byte(obj) is None:
        return None, "warehouse_billing is bytes but no per-byte price (usd_per_tib_scanned) is set"
    if b == "bytes":
        unit = (f"${obj['usd_per_tib_scanned']:g}/TiB" if obj.get("usd_per_tib_scanned")
                else f"${obj['usd_per_tb_scanned']:g}/TB")
        unpriced = (sum(1 for q in live if q["bytes"] is None),
                    sum(1 for t in builds if t["bytes"] is None))
        if any(unpriced):
            # A null is "not reported" (a host older than 0.18.12 behind a proxy reports none),
            # never 0: a bill by bytes missing some of them is not known.
            return None, (f"billed by bytes at {unit}, and {unpriced[0]} queries and {unpriced[1]} "
                          f"builds report no bytes, so the cost is not known")
        # Every byte count is known here, and a per-byte price is set.
        usd = sum(scan_usd(q["bytes"], obj) * q["count"] * (1 - q["cache"]) for q in live)
        usd += sum(scan_usd(t["bytes"], obj) * every(t) for t in builds)
        floor = obj.get("min_bytes_per_query") or MIN_BYTES
        return usd, f"bytes scanned at {unit}, at least {floor / MIB:g} MiB a query, cached runs free"
    rate = obj.get("usd_per_compute_hour")
    if rate is None:
        return None, f"warehouse_billing is {b} but usd_per_compute_hour is not set"
    untimed = (sum(1 for q in live if q["ms"] is None), sum(1 for t in builds if t["ms"] is None))
    if any(untimed):
        # A time nobody measured is unknown, never 0 s: a bill by time missing some is not known.
        return None, (f"billed by {b} at ${rate:g}/hour, and {untimed[0]} queries and {untimed[1]} builds "
                      f"have no time, so the cost is not known")
    run_ms = sum(q["ms"] * q["count"] * (1 - q["cache"]) for q in live)
    build_ms = sum(t["ms"] * every(t) for t in builds)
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
    up += sum(max(t["ms"] / 1000 + suspend, minimum) * every(t) for t in builds)
    return up / 3600 * rate, (f"hours the warehouse runs at ${rate:g}/hour: {runs:g} runs a day over "
                              f"{hours:g} h, suspending {suspend:g} s after the last, at least "
                              f"{minimum:g} s a resume")


def lake_usd(obj: dict[str, Any], read_ms: float, write_ms: float | None,
                 stored_bytes: float | None) -> tuple[float | None, float | None]:
    """(compute, storage) dollars a day in the lake: reads and build writes at
    `lake_usd_per_compute_hour`, stored bytes at `lake_usd_per_gb_month`.
    Each is None (unknown) when there is something to pay for and its rate
    is unset, or the build time or stored bytes are unknown; a rate of 0 set on purpose
    prices them at $0.
    A monthly free allowance (`lake_free_compute_hours_per_month`,
    `lake_free_storage_gb`) comes off first, spread over 30 days; it is
    the organization's, so leave it unset unless this package is all it runs."""
    rate = obj.get("lake_usd_per_compute_hour")
    if write_ms is None:
        # A build whose time is unknown: its compute is unknown too.
        return None, storage_usd(obj, stored_bytes, "lake_usd_per_gb_month",
                                 obj.get("lake_free_storage_gb") or 0)
    hours = (read_ms + write_ms) / 3.6e6
    hours = max(0.0, hours - (obj.get("lake_free_compute_hours_per_month") or 0) / 30)
    compute = 0.0 if not hours else None if rate is None else hours * rate
    return compute, storage_usd(obj, stored_bytes, "lake_usd_per_gb_month",
                                obj.get("lake_free_storage_gb") or 0)


def storage_usd(obj: dict[str, Any], stored_bytes: float | None, price_key: str,
                free_gb: float = 0) -> float | None:
    """Dollars a day to store `stored_bytes` at `obj[price_key]` per 10^9
    bytes a month, less `free_gb`: nothing when nothing is stored, None when
    the bytes are unknown or there is something to pay for and the price is
    unset."""
    if stored_bytes is None:
        return None
    gb = max(0.0, stored_bytes / 1e9 - free_gb)
    if not gb:
        return 0.0
    price = obj.get(price_key)
    return None if price is None else gb * price / 30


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
# Tables that hold a whole source's rows: a stored copy, and an extract.
STORED_KINDS = ("materialized", "extract")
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
       or counted). Measured on a hosted deployment, such tables answer in tens of ms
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
       its rows (`simulate --count-rows`), or build it and measure. An
       unknown is not "no gain": `cannot_tell` says what is missing.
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
    name = table.get("name") or f"the {table.get('kind')} of {table.get('source')}"
    missing = (f"no replay has timed {name}, which holds {rows:,.0f} rows: build it and replay it" if rows is not None
               else f"the rows of {name} are not known: "
                    + ("the count failed" if table.get("rows_count_failed") else "simulate --count-rows counts them"))
    return {"cannot_tell": missing,
            "ms": live, "low": min(lo, live), "high": live * 30,
            "method": "unmeasured large table: no gain assumed until a build is measured"
                      + ("" if rows is not None else " (rows unknown: the count failed)"
                         if table.get("rows_count_failed") else " (rows unknown)")}


def read_speed_source(obj: dict[str, Any], key: str) -> str:
    """Where a stored copy's read speed `key` comes from, in words: a
    calibration (simulate --calibrate, which says the replay it measured),
    eval.toml's [performance], or the built-in default. The one place the
    simulator's label for a read speed is built."""
    said = (obj.get("read_speed_sources") or {}).get(key)
    if said:
        return said
    if obj.get(key):
        return f"{key} in eval.toml"
    return "the built-in default (measured once on a hosted deployment, not on this target)"


def stored_read_ms(table: dict[str, Any], row: dict[str, Any],
                   obj: dict[str, Any]) -> tuple[float, str] | None:
    """About how long `row`'s query takes on a stored copy of its source, from
    the copy's size and a measured read speed, and how that was worked out.
    None when the table is not a stored copy or its rows are not known.

    The copy holds the source's rows, so the query reads at most all of them:
    rows over `stored_scan_rows_per_second`, or over
    `stored_distinct_rows_per_second` when the query counts distinct values
    (`row["distinct_count"]`), which a hosted deployment measured far slower. Added
    to `table_read_ms`, the time any table read takes."""
    # An extract is read like a stored copy: the source's rows in the lake
    # (provisional: no extract has been read and timed).
    if table.get("kind") not in STORED_KINDS or table.get("rows") is None:
        return None
    distinct = bool(row.get("distinct_count"))
    key = "stored_distinct_rows_per_second" if distinct else "stored_scan_rows_per_second"
    speed = obj.get(key) or (STORED_DISTINCT_ROWS_PER_SECOND if distinct else STORED_SCAN_ROWS_PER_SECOND)
    ms = round(obj["table_read_ms"] + table["rows"] / speed * 1000, 1)
    return ms, (f"stored copy, from its size: {table['rows']:,.0f} rows at {speed:,.0f} rows a second"
                + (" (a distinct count)" if distinct else "")
                + f", {read_speed_source(obj, key)}")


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
    if table.get("tableId") or m.get("kind") not in STORED_KINDS:
        return bool(table.get("tableId")) and m.get("table") == table["tableId"]
    return True


def measured_reads(replay_rows: list[dict[str, Any]], run: str | None = None) -> dict[str, dict[str, Any]]:
    """What a replay of built tables measured, per query a table answered:
    the warm (fastest) call and the median, the table that answered and its
    source, the query's text, and the replay (`run`). A query whose table
    was timed on live (`table_time` False, as under simulated
    materialization) measured no table read and is skipped."""
    out = {}
    for r in replay_rows:
        sb = r.get("served_by") or {}
        if sb.get("kind") in ("live", None) or r.get("min_ms") is None or r.get("table_time") is False:
            continue
        out[r["qid"]] = {"warm_ms": r["min_ms"], "median_ms": r.get("median_ms"),
                         "table": sb.get("tableId"), "kind": sb.get("kind"),
                         "source": r.get("source") or (r.get("shape") or {}).get("sourceName"),
                         "query": r.get("query"), "run": run}
    return out


# ------------------------------------------------------------------ budget

BUDGET_STEPS = (1.0, 1.1, 1.5)


UNPRICED = "unpriced"


def within_budget(usd: float | None, obj: dict[str, Any], baseline_usd: float | None) -> str | None:
    """Why `usd` a day breaks the budget, or None. The budget is a share of
    today's all-live cost (`max_cost_vs_baseline`, 1.1 is 110%) and/or a
    dollar cap (`max_usd_per_day`). With either set and `usd` unknown, the
    option is unpriced: a budget it cannot be checked against is not met."""
    cap = obj.get("max_usd_per_day")
    share = obj.get("max_cost_vs_baseline")
    if usd is None:
        if cap or share:
            return (f"{UNPRICED}: its cost a day is unknown, so "
                    f"{'max_usd_per_day' if cap else 'max_cost_vs_baseline'} cannot be checked; "
                    f"set the prices it needs ([performance] usd_*, lake_usd_*)")
        return None
    if cap and usd > cap:
        return f"costs ${usd:.4g} a day, over max_usd_per_day ${cap:g}"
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
    if table.get("kind") in STORED_KINDS and table.get("rows") is not None:
        return False    # forecast from its size and a measured read speed
    return not any(measured_here(m, table) for r in rows for m in measurements(obj, r))
