#!/usr/bin/env python3
"""What a day of queries and builds costs on each kind of warehouse, and how
long a query a table answers will take. Stdlib only; read by simulate.py.

Warehouses bill four ways (`[performance] warehouse_billing`):

- `bytes`: per byte scanned, each query billed at least `min_bytes_per_query`
  (BigQuery on demand: `usd_per_tib_scanned = 6.25`, per TiB of 2^40 bytes,
  10 MiB minimum). A result the cache answers (0 bytes) is free.
- `time`: per unit of compute a query uses (BigQuery editions slots,
  MotherDuck Pulse). How many slots or units a query takes does not follow
  from how long it runs, so its dollars are not predicted: its time is.
- `uptime`: per second the warehouse is running, not per query (Snowflake,
  Databricks SQL). Each resume bills at least `min_resume_seconds` and the
  warehouse stays up `auto_suspend_seconds` after its last query, so one
  query in an idle stretch costs minutes, and ten queries in the same minute
  cost about the same. The one number spreads the queries evenly over
  `active_hours_per_day`; an always-on warehouse is `active_hours_per_day =
  24` with a long suspend, and saves nothing. A query has no cost of its own
  here, so two bounds go with it: the warehouse already runs for others, or
  this workload is all it runs (uptime_bounds).
- `fixed`: a database you pay for whether it runs or not (Postgres, MySQL,
  SQL Server, self-hosted Trino). A query costs nothing extra; its time is
  load on that database, reported in ms, not dollars.

A managed lake (a host's DuckLake, where an extract lives) bills compute
while it answers from or writes a table it stores (`lake_usd_per_compute_hour`,
per second), and storage by the GB-month. A query the warehouse answers costs
nothing in the lake.

The read forecast (`read_forecast`) is measured, not modeled, wherever it
can be: see reference/query-performance.md, "4b. Simulate, before building".
"""
from __future__ import annotations

import bisect
import functools
import math
import re
from typing import Any, Iterable

import rules

BILLINGS = ("bytes", "time", "uptime", "fixed")
DAY_S = 86_400

# The price card: every `[performance]` input that prices a query, a build or
# a stored byte, or bounds an option, as (column, type, allowed values). It is
# the price card columns of record.py's `workflow` row; reference/latency-data.md gives each
# its unit and what null means.
PRICE_CARD: tuple[tuple[str, str, tuple[str, ...] | None], ...] = (
    ("warehouse_billing", "varchar", (*BILLINGS, "")),
    ("usd_per_tib_scanned", "double", None), ("usd_per_tb_scanned", "double", None),
    ("min_bytes_per_query", "double", None), ("free_tib_per_month", "double", None),
    ("usd_per_compute_hour", "double", None),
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
    if obj.get("usd_per_tib_scanned") is not None and obj.get("usd_per_tb_scanned") is not None:
        raise SystemExit("Invalid eval.toml on 'performance': both usd_per_tib_scanned and "
                         "usd_per_tb_scanned are set; expected one. Fix: keep usd_per_tib_scanned "
                         "(BigQuery's unit) and delete usd_per_tb_scanned")
    if obj.get("usd_per_tib_scanned") is not None:
        return obj["usd_per_tib_scanned"] / TIB
    if obj.get("usd_per_tb_scanned") is not None:
        return obj["usd_per_tb_scanned"] / 1e12
    return None


def billing(obj: dict[str, Any]) -> str | None:
    """How the source warehouse bills, from `warehouse_billing`, else from
    which price is set: a per-byte price is bytes, `usd_per_compute_hour`
    uptime, the one bill by the hour that is priced. None when nothing is priced."""
    b = obj.get("warehouse_billing")
    if b:
        if b not in BILLINGS:
            raise SystemExit(f"Invalid eval.toml on 'performance.warehouse_billing': expected one "
                             f"of {', '.join(BILLINGS)}, got {b!r}. Fix: warehouse_billing = \"bytes\"")
        return b
    if per_byte(obj) is not None:
        return "bytes"
    if obj.get("usd_per_compute_hour") is not None:
        return "uptime"
    return None


def billed_bytes(scanned: float | None, obj: dict[str, Any], tables: int = 1) -> float | None:
    """The bytes a warehouse bills for one query: none when it scanned none
    (the result cache answered it), else at least the minimum for each of the
    `tables` it reads when the warehouse bills by bytes (BigQuery bills at
    least 10 MiB a query, and a table). Unreported (None) stays unknown."""
    if scanned is None or scanned == 0:
        return scanned
    if billing(obj) != "bytes":
        return scanned
    return max(scanned, (obj.get("min_bytes_per_query") or MIN_BYTES) * max(1, tables))


# Why a warehouse billed by the compute a query uses gets no dollars.
NOT_BY_SECONDS = ("not priced: this warehouse bills the slots or compute units a query uses, which do not follow "
                  "from how long it runs, so its cost is given as time")


def scan_usd(scanned: float | None, obj: dict[str, Any], tables: int = 1) -> float | None:
    """What one query's scan costs on a warehouse billed by bytes: nothing
    when it scanned nothing (the result cache answered it), else at least the
    minimum. Unreported bytes (None) cost unknown, not nothing. The history
    model prices each logged query by the same rule (query_usd_sql)."""
    billed = billed_bytes(scanned, {**obj, "warehouse_billing": "bytes"}, tables)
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
            f"when {billing} = 'fixed' then 0.0 end)")


def query_usd(ran_on: str, ms: float | None, scanned: float | None,
              obj: dict[str, Any]) -> float | None:
    """What one query cost where it ran: in the lake, compute time at the
    lake's rate; on the warehouse, its scan, or nothing on a fixed-cost
    database. None on a warehouse billed by uptime, where one query has no
    cost of its own (see warehouse_usd), on one billed by the compute a query
    uses (NOT_BY_SECONDS), and when its time or the rate it needs is unknown:
    never $0."""
    if ran_on == rules.LAKE:
        rate = obj.get("lake_usd_per_compute_hour")
        return None if rate is None or ms is None else ms / 3.6e6 * rate
    b = billing(obj)
    if b == "bytes":
        return scan_usd(scanned, obj)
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
    table refreshes as its domain's freshness needs). An entry's `tables` is
    how many tables it reads (1 when left out). `free_tib_per_month` comes off
    first, spread over 30 days: it is the billing account's, so leave it unset
    unless this workload is all the account runs."""
    every = lambda t: t.get("per_day") or per_day  # noqa: E731
    b = billing(obj)
    if b is None:
        return None, obj.get("not_priced") or "no warehouse price set"
    if b == "fixed":
        return 0.0, "fixed-cost database: a query costs nothing extra"
    if b == "time":
        return None, NOT_BY_SECONDS
    if b == "bytes" and per_byte(obj) is None:
        return None, "warehouse_billing is bytes but no per-byte price (usd_per_tib_scanned) is set"
    if b == "bytes":
        unit = (f"${obj['usd_per_tib_scanned']:g}/TiB" if obj.get("usd_per_tib_scanned") is not None
                else f"${obj['usd_per_tb_scanned']:g}/TB")
        unpriced = (sum(1 for q in live if q["bytes"] is None),
                    sum(1 for t in builds if t["bytes"] is None))
        if any(unpriced):
            # A null is "not reported" (a host older than 0.18.12 behind a proxy reports none),
            # never 0: a bill by bytes missing some of them is not known.
            return None, (f"billed by bytes at {unit}, and the bytes of {counted(*unpriced)} are not reported, so the "
                          f"cost is not known")
        # Every byte count is known here, and a per-byte price is set.
        usd = sum(scan_usd(q["bytes"], obj, q.get("tables") or 1) * q["count"] * (1 - q["cache"]) for q in live)
        usd += sum(scan_usd(t["bytes"], obj, t.get("tables") or 1) * every(t) for t in builds)
        free = (obj.get("free_tib_per_month") or 0) * TIB / 30
        usd = max(0.0, usd - free * per_byte(obj))
        floor = obj.get("min_bytes_per_query") or MIN_BYTES
        return usd, (f"bytes scanned at {unit}, at least {floor / MIB:g} MiB a query and a table, cached runs free"
                     + (f", after {obj['free_tib_per_month']:g} TiB free a month" if free else ""))
    rate = obj.get("usd_per_compute_hour")
    if rate is None:
        return None, f"warehouse_billing is {b} but usd_per_compute_hour is not set"
    untimed = (sum(1 for q in live if q["ms"] is None), sum(1 for t in builds if t["ms"] is None))
    if any(untimed):
        # A time nobody measured is unknown, never 0 s: a bill by time missing some is not known.
        return None, (f"billed by {b} at ${rate:g}/hour, and the time of {counted(*untimed)} is not known, so the cost "
                      f"is not known")
    run_ms = sum(q["ms"] * q["count"] * (1 - q["cache"]) for q in live)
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
    # The log's own times say when it is up; without them the guess stays between the least and the most.
    least, most, known = uptime_seconds(obj, live, builds, per_day)
    if known == "the log's own times":
        return most / 3600 * rate, (f"hours the warehouse runs at ${rate:g}/hour, from the times of the log's own runs, "
                                    f"suspending {suspend:g} s after the last, at least {minimum:g} s a resume")
    up = min(max(up, least), most)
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
# There is no built-in speed for reading a larger stored copy. Distinct
# counts have been measured at 220,000 to over 5 million rows a second, so any
# default ranks copies on a guess. `[performance]
# stored_scan_rows_per_second` and `stored_distinct_rows_per_second` hold what
# was measured on this target (simulate --calibrate writes them).
# The forecast is of a warm read, `table_read_ms` (40), since a table refreshed
# daily is read warm by every query but the first; the first read after a build
# is slower (about 300 ms on a table of 302,560 rows) and is not modelled.
# Tables that hold a whole source's rows: a stored copy, and an extract.
STORED_KINDS = ("materialized", "extract")
# A fit of a large table's read time on its size missed by this factor when
# each measured query was held out, so the estimate's band is this wide.
STORED_READ_ERROR = 4.0


def read_forecast(table: dict[str, Any], row: dict[str, Any],
                  obj: dict[str, Any]) -> dict[str, Any]:
    """How long `row`'s query takes when `table` answers it: `ms`, a `low`-`high`
    band, and the `method`, best first:

    1. `measured`: a replay of this table, built, timed this query
       (`obj["measured"][qid]`: its warm and median times), and `bytes`,
       what the read reported.
    2. `small table`: the table holds at most `small_table_rows` rows (known
       or counted). Measured on a hosted deployment, such tables answer in tens of ms
       to about 150 ms whatever the query: `table_read_ms`, inside
       `table_read_band`.
    3. `stored copy, from its size`: a stored copy of a source (not a
       rollup) whose rows are known, on a target whose read speed is known
       (read_speed_known). Publisher cannot simulate this read: its
       dry run says whether the table would build and serve, and how large it
       would be, never how long a query on it takes. So the time is the
       table's rows over a measured read speed (`stored_read_ms`), with a band
       of 4 times either way, the error that estimate had when it was checked.
    4. `unmeasured large table`: anything else (a large rollup, a rollup
       whose count failed, a stored copy whose rows nobody counted, or one on
       a target whose read speed nobody measured). The forecast is the live time, no
       gain, with a band from the small-table time to 30 times live: count
       its rows (`simulate --count-rows`), or build it and measure. An
       unknown is not "no gain": `cannot_tell` says what is missing.
    """
    m = next((m for m in measurements(obj, row) if measured_here(m, table)), None)
    if m:
        return {"ms": m["warm_ms"], "low": m["warm_ms"], "high": max(m["warm_ms"], m.get("median_ms") or 0),
                "method": "measured" + (f" in {m['run']}" if m.get("run") else ""), "bytes": m.get("bytes")}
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
    missing = (f"how fast this target reads {name} ({rows:,.0f} rows) is not known: build it and measure"
               if rows is not None
               else f"the rows of {name} are not known: "
                    + ("the count failed" if table.get("rows_count_failed") else "simulate --count-rows counts them"))
    return {"cannot_tell": missing,
            "ms": live, "low": min(lo, live), "high": live * 30,
            "method": "unmeasured large table: no gain assumed until a build is measured"
                      + ("" if rows is not None else " (rows unknown: the count failed)"
                         if table.get("rows_count_failed") else " (rows unknown)")}


def speed_key(row: dict[str, Any]) -> str:
    """The read speed that forecasts `row` on a stored copy."""
    return "stored_distinct_rows_per_second" if row.get("distinct_count") else "stored_scan_rows_per_second"


def read_speed_known(row: dict[str, Any], obj: dict[str, Any]) -> bool:
    """Whether the speed that forecasts `row` on a stored copy is this
    target's: calibrated (simulate --calibrate) or set in eval.toml."""
    return bool(obj.get(speed_key(row)))


def read_speed_source(obj: dict[str, Any], key: str) -> str:
    """Where a stored copy's read speed `key` comes from, in words: a
    calibration (simulate --calibrate, which says the replay it measured) or
    eval.toml's [performance]. The one place the simulator's label for a read
    speed is built."""
    return (obj.get("read_speed_sources") or {}).get(key) or f"{key} in eval.toml"


def stored_read_ms(table: dict[str, Any], row: dict[str, Any],
                   obj: dict[str, Any]) -> tuple[float, str] | None:
    """About how long `row`'s query takes on a stored copy of its source, from
    the copy's size and a measured read speed, and how that was worked out.
    None when the table is not a stored copy, or its rows or the speed this
    target reads one at are not known.

    The copy holds the source's rows, so the query reads at most all of them:
    rows over `stored_scan_rows_per_second`, or over
    `stored_distinct_rows_per_second` when the query counts distinct values
    (`row["distinct_count"]`), which a hosted deployment measured far slower. Added
    to `table_read_ms`, the time any table read takes."""
    # An extract is read like a stored copy: the source's rows in the lake
    # (provisional: no extract has been read and timed).
    if table.get("kind") not in STORED_KINDS or table.get("rows") is None or not read_speed_known(row, obj):
        return None
    distinct = bool(row.get("distinct_count"))
    key = speed_key(row)
    speed = obj[key]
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
                         # 0 bytes is the result cache's answer, not what a read of the table costs.
                         "bytes": r.get("query_cost_bytes") or None, "table": sb.get("tableId"), "kind": sb.get("kind"),
                         "source": r.get("source") or (r.get("shape") or {}).get("sourceName"),
                         "query": r.get("query"), "run": run}
    return out


# ------------------------------------------------------------------ budget

BUDGET_STEPS = (1.0, 1.1, 1.5)


UNPRICED = "unpriced"

# What a check of one limit says of an option. A limit is met only when the top
# of the option's range is within it: a range that crosses the limit, or a
# number nobody knows, is not a pass.
MEETS, OVER, MAY_BE_OVER, CANNOT_CHECK = "meets", "over", "may be over", "cannot be checked"


def held(low: float | None, high: float | None, limit: float) -> str:
    """How a `low` to `high` range stands against `limit`."""
    if low is not None and low > limit * (1 + 1e-9):
        return OVER
    if low is None or high is None:
        return CANNOT_CHECK
    return MEETS if high <= limit * (1 + 1e-9) else MAY_BE_OVER


def usd_text(low: float | None, high: float | None) -> str:
    """A cost in dollars, or its range."""
    if low is None:
        return "unknown dollars"
    if high is None:
        return f"at least ${low:.3g}"
    return f"${low:.3g}" if f"{low:.3g}" == f"{high:.3g}" else f"${low:.3g} to ${high:.3g}"


def bytes_text(low: float | None, high: float | None) -> str:
    """Bytes, or their range, in the unit a person would say."""
    if low is None:
        return "unknown bytes"
    if high is None:
        return f"at least {bytes_text(low, low)}"
    for size, name in ((1e12, "TB"), (1e9, "GB"), (1e6, "MB"), (1, "bytes")):
        if high >= size or size == 1:
            a, b = (f"{x / size:.3g}" if size > 1 else f"{x:.0f}" for x in (low, high))
            return f"{a} {name}" if a == b else f"{a} to {b} {name}"
    return "0 bytes"


def time_text(ms: float) -> str:
    """A length of time in the unit a person would say it in."""
    s = ms / 1000
    return f"{ms:.3g} ms" if s < 1 else f"{s:.3g} s" if s < 120 else f"{s / 60:.3g} min" if s < 7200 else f"{s / 3600:.3g} h"


def times_text(low: float | None, high: float | None) -> str:
    if low is None:
        return "an unknown time"
    if high is None:
        return f"at least {time_text(low)}"
    return time_text(low) if time_text(low) == time_text(high) else f"{time_text(low)} to {time_text(high)}"


def measured_in(obj: dict[str, Any], live: list[dict[str, Any]]) -> str:
    """What this warehouse's cost is counted in without a price: `bytes` when
    it bills by them, or when nothing says how it bills and every query
    reported its own; else `ms`, the time it works."""
    b = billing(obj)
    if b == "bytes" or (b is None and live and all(q["bytes"] is not None for q in live)):
        return "bytes"
    return "ms"


def bound(entries: list[dict[str, Any]], end: str) -> list[dict[str, Any]]:
    """The queries or builds of a day at one end (`low`, `high`) of their
    ranges. A number with no range is itself at both ends."""
    return [{**e, **{k: e[f"{k}_{end}"] for k in ("bytes", "ms") if f"{k}_{end}" in e}} for e in entries]


def day_bytes(obj: dict[str, Any], live: list[dict[str, Any]], builds: list[dict[str, Any]],
              per_day: float) -> float | None:
    """The bytes a day of queries and builds is billed for, None when any is unknown."""
    if any(e["bytes"] is None for e in [*live, *builds]):
        return None
    return (sum(billed_bytes(q["bytes"], obj, q.get("tables") or 1) * q["count"] * (1 - q["cache"]) for q in live)
            + sum(billed_bytes(t["bytes"], obj, t.get("tables") or 1) * (t.get("per_day") or per_day) for t in builds))


def day_ms(live: list[dict[str, Any]], builds: list[dict[str, Any]], per_day: float) -> float | None:
    """How long the warehouse works in a day of queries and builds, None when any time is unknown."""
    if any(e["ms"] is None for e in [*live, *builds]):
        return None
    return (sum(q["ms"] * q["count"] * (1 - q["cache"]) for q in live)
            + sum(t["ms"] * (t.get("per_day") or per_day) for t in builds))


@functools.lru_cache(maxsize=256)
def awake_seconds(runs: tuple[tuple[float, float], ...], suspend: float, minimum: float) -> float:
    """How long a warehouse that runs only these is billed for: `runs` are
    (start, length) in seconds. It wakes for a run, stays up `suspend` after the
    last one, and bills at least `minimum` each time it wakes."""
    total, begin, end = 0.0, None, 0.0
    for start, length in sorted(runs):
        if begin is not None and start <= end:
            end = max(end, start + length + suspend)
            continue
        if begin is not None:
            total += max(end - begin, minimum)
        begin, end = start, start + length + suspend
    return total + (max(end - begin, minimum) if begin is not None else 0.0)


def uptime_seconds(obj: dict[str, Any], live: list[dict[str, Any]], builds: list[dict[str, Any]],
                   per_day: float) -> tuple[float, float, str]:
    """The least and the most seconds a day a warehouse billed while it runs is
    up for this work, and how the most was worked out; every time is known.
    Least: it already runs for others, so this work adds only its own seconds.
    Most: it runs for nothing else, so it wakes for each run and stays up until
    it suspends. A query's `at` (when each of its runs started, in seconds,
    over `at_days`) says which runs share a wake-up; without it, or when
    `count` is no longer the log's rate, every run is taken to wake it. A run
    the result cache answers wakes nothing: a query it always answers is left
    out, and where it answers some, the log does not say which, so the most is
    the lesser of every run at its time and each uncached run by itself."""
    suspend, minimum = obj.get("auto_suspend_seconds") or 600.0, obj.get("min_resume_seconds") or 60.0
    timed = bool(live) and all(q.get("at") and q.get("at_days")
                               and math.isclose(len(q["at"]) / q["at_days"], q["count"], rel_tol=0.01) for q in live)
    up = sum(max(q["ms"] / 1000 + suspend, minimum) * q["count"] * (1 - q["cache"]) for q in live)
    some = any(0 < q["cache"] < 1 for q in live)
    if timed:
        at = awake_seconds(tuple((t, q["ms"] / 1000) for q in live if q["cache"] < 1 for t in q["at"]), suspend,
                           minimum) / live[0]["at_days"]
        up = min(up, at) if some else at
    up += sum(max(t["ms"] / 1000 + suspend, minimum) * (t.get("per_day") or per_day) for t in builds)
    most = min(up, DAY_S)
    return (min((day_ms(live, builds, per_day) or 0.0) / 1000, most), most,
            "each run waking it by itself, since the log's times are not known" if not timed else
            "the log's own times" + (", which do not say which runs the result cache answered" if some else ""))


def uptime_bounds(obj: dict[str, Any], live: list[dict[str, Any]], builds: list[dict[str, Any]],
                  per_day: float) -> tuple[float | None, float | None, str]:
    """uptime_seconds in dollars, from each query's and build's own range."""
    rate = obj.get("usd_per_compute_hour")
    low, high = ((bound(live, e), bound(builds, e)) for e in ("low", "high"))
    if rate is None or day_ms(*low, per_day) is None:
        return None, None, ""
    least = uptime_seconds(obj, *low, per_day)[0] / 3600 * rate
    if day_ms(*high, per_day) is None:
        return least, None, ""
    _, most, how = uptime_seconds(obj, *high, per_day)
    return least, most / 3600 * rate, how


def warehouse_bounds(obj: dict[str, Any], live: list[dict[str, Any]], builds: list[dict[str, Any]],
                     per_day: float) -> tuple[float | None, float | None]:
    """The least and the most the source warehouse costs a day (warehouse_usd's
    dollars), from each query's and build's own range."""
    if billing(obj) == "uptime":
        return uptime_bounds(obj, live, builds, per_day)[:2]
    return (warehouse_usd(obj, bound(live, "low"), bound(builds, "low"), per_day)[0],
            warehouse_usd(obj, bound(live, "high"), bound(builds, "high"), per_day)[0])


def break_even(build: tuple[float | None, float | None], live: float | None,
               read: tuple[float | None, float | None]) -> tuple[float | None, float | None]:
    """How many reads between two refreshes pay for one build, least and most:
    the build over what one read saves. `build` and `read` are (low, high) in
    one unit, bytes or time; `live` is what one run costs today. The least is
    math.inf when a read of the table costs no less than the live run even at
    its best: no number of reads pays. The most is None when it is unknown,
    or when a read may save nothing."""
    if live is None or build[0] is None or read[0] is None:
        return None, None
    if live <= read[0]:
        return math.inf, math.inf
    low = build[0] / (live - read[0])
    if build[1] is None or read[1] is None or live <= read[1]:
        return low, None
    return low, build[1] / (live - read[1])


def pays(reads: float | None, need: tuple[float | None, float | None]) -> str | None:
    """Whether `reads` between refreshes pay for a build that `need`s this many
    (break_even): `yes`, `no`, `about even` inside the range, None when unknown,
    which it is when they reach the least it needs and the most is not known."""
    if reads is None or need[0] is None:
        return None
    if reads < need[0]:
        return "no"
    if need[1] is None:
        return None
    return "about even" if reads < need[1] else "yes"


def day_cost(prices: dict[str, Any], queries: dict[str, dict[str, Any]], tables: Iterable[dict[str, Any]] = ()) -> dict[str, Any]:
    """What a day of `queries` costs with `tables` stored, and with none what it costs now.

    `prices` is a run's row, with `managed`: whether the tables are copies in managed storage, which then answers and stores
    them. `queries`: {id: runs a day, and the ms and bytes of one live run}. A table: `reads` ({id: ms and bytes of one run
    it answers}), `build_ms`, `build_bytes`, `stored_bytes`, `refreshes_per_day`. A query that several tables answer counts at the
    cheapest of them. It is counted first in what the warehouse bills (`unit`: bytes read, or ms it works), and dollars are that
    times the price. `parts` holds the dollars of each part as (low, high), None when a price or a number is missing; `usd` adds
    the known ones up, and `unknown` names the others. `amount` is the one number two sets of tables are compared by. A query
    whose bytes (or time) nobody knows is left out on every side, and named in `left_out`. `reads_in`: what a read of a table is counted in."""
    tables, managed = list(tables), bool(prices.get("managed"))
    store, hourly = prices.get("store_usd_per_gb_month"), prices.get("store_usd_per_compute_hour")
    obj = {"usd_per_tib_scanned": prices.get("usd_per_tib"), "usd_per_compute_hour": prices.get("usd_per_compute_hour"),
           "usd_per_gb_month": store, "lake_usd_per_gb_month": store, "lake_usd_per_compute_hour": hourly}
    timed = [q for q in queries.values() if q["ms"] is not None]
    unit = measured_in(obj, timed)
    known = {i: q for i, q in queries.items() if q[unit] is not None}
    live, reads, by = [], [], "ms" if managed else unit
    for i, q in known.items():
        its = [t["reads"][i] for t in tables if i in t["reads"] and t["reads"][i][by] is not None]
        (reads if its else live).append({**(min(its, key=lambda r: r[by]) if its else q), "count": q["runs"], "cache": 0.0})
    builds = [{"ms": t["build_ms"], "bytes": t["build_bytes"], "per_day": t["refreshes_per_day"]} for t in tables]
    built = [b for b in builds if b[unit] is not None]
    here = live + ([] if managed else reads)        # what the warehouse answers

    def usd(qs: list[dict[str, Any]], bs: list[dict[str, Any]]) -> tuple[float, float] | None:
        low, high = warehouse_bounds(obj, qs, bs, 0)
        return None if low is None or high is None else (low, high)

    def lake(ms: float | None) -> float | None:
        return lake_usd(obj, 0.0, ms, 0)[0]
    read_ms = sum(r["ms"] * r["count"] for r in reads) if managed else 0.0
    write_ms = (None if any(b["ms"] is None for b in builds) else sum(b["ms"] * b["per_day"] for b in builds)) if managed else 0.0
    stored = None if any(t["stored_bytes"] is None for t in tables) else sum(t["stored_bytes"] for t in tables)
    kept = storage_usd(obj, stored, "usd_per_gb_month")
    building = usd([], builds)
    parts = {"still live": usd(live, []), "from the table": ((lake(read_ms),) * 2 if lake(read_ms) is not None else None) if managed else usd(reads, []),
             "builds": None if building is None or lake(write_ms) is None else tuple(x + lake(write_ms) for x in building),
             "storage": None if kept is None else (kept, kept)}
    whole = usd(here, built)        # one sum, so that a warehouse billed while it runs is never up for more than a day
    rest = [parts["storage"], *([parts["from the table"], (lake(write_ms),) * 2 if lake(write_ms) is not None else None] if managed else [])]
    total = None if whole is None else tuple(x + sum(r[n] for r in rest if r) for n, x in enumerate(whole))
    used = {"bytes": day_bytes(obj, here, built, 0) if unit == "bytes" else None, "ms": day_ms(here, built, 0)}
    return {"unit": unit, "billing": billing(obj), "parts": parts, "usd": total, "unknown": [k for k, v in parts.items() if v is None],
            "builds_known": len(built) == len(builds),
            "bytes": used["bytes"], "work_ms": used["ms"], "left_out": sorted(set(queries) - set(known)), "reads_in": by,
            "query_ms": sum(q["ms"] * q["count"] for q in live + reads if q["ms"] is not None),
            "amount": total[0] if total is not None else used[unit]}


def build_pays(prices: dict[str, Any], queries: dict[str, dict[str, Any]], table: dict[str, Any]) -> tuple[str | None, float, float | None]:
    """Whether a table's reads pay for its builds (pays), the reads between two builds, and how many it needs. In what the
    warehouse bills, over the queries it answers and whose cost is known both ways."""
    managed, unit = bool(prices.get("managed")), day_cost(prices, queries)["unit"]
    obj = {"usd_per_tib_scanned": prices.get("usd_per_tib"), "usd_per_compute_hour": prices.get("usd_per_compute_hour")}
    both = [(queries[i], r) for i, r in table["reads"].items() if None not in (queries[i][unit], r[unit])]
    runs = sum(q["runs"] for q, _ in both)
    one = (lambda n: billed_bytes(n, obj)) if unit == "bytes" else (lambda n: n)
    build = table["build_bytes" if unit == "bytes" else "build_ms"]
    if not runs or build is None or not table["refreshes_per_day"]:
        return None, 0.0, None
    was = sum(one(q[unit]) * q["runs"] for q, _ in both) / runs
    read = 0.0 if managed else sum(one(r[unit]) * q["runs"] for q, r in both) / runs
    need = break_even((one(build),) * 2, was, (read, read))
    return pays(runs / table["refreshes_per_day"], need), runs / table["refreshes_per_day"], need[0]


# Publisher names a source it refused `<name>@file://<its file>`: a path on the machine that ran the dry run.
FILE_MARK = "@file://"
# The keys of a table, and of what is told of one, that hold its name and nothing else.
NAME_KEYS = ("name", "plan_name", "source", "table")


def short_name(name: str) -> str:
    """A table's name without its file. The whole text is the name, so a folder of any spelling is left out."""
    return name.partition(FILE_MARK)[0]


def path_names(value: Any) -> set[str]:
    """Every full name with a file in it that a simulation, an option or a table holds as a name."""
    if isinstance(value, dict):
        own = [value.get(k) for k in NAME_KEYS] + list(value.get("never_picked") or {})
        return {x for x in own if isinstance(x, str) and FILE_MARK in x}.union(*map(path_names, value.values()))
    return set().union(*map(path_names, value)) if isinstance(value, (list, tuple)) else set()


def without_paths(text: str, names: Iterable[str] = ()) -> str:
    """Text with each table's short name. `names` are the full names it may hold (path_names), each left out whole.
    Any other is found by its pattern, which ends at a space or a bracket: a name known should be given."""
    for full in sorted(names, key=len, reverse=True):
        text = text.replace(full, short_name(full))
    return re.sub(FILE_MARK + r"[^\s,;:)\]\"']*", "", text)


def short_tables(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """An option's tables with no file path in any text of them."""
    names = path_names(tables)

    def short(v: Any) -> Any:
        if isinstance(v, dict):
            return {k: short(x) for k, x in v.items()}
        return [short(x) for x in v] if isinstance(v, (list, tuple)) else \
            without_paths(v, names) if isinstance(v, str) else v
    return short(list(tables))


def candidate_name(t: dict[str, Any]) -> str:
    """The name a search gives a table it leaves out (choose), and the report looks it up by."""
    return t.get("name") or f"{t['kind']} {t['source']}"


def counted(queries: int = 0, builds: int = 0) -> str:
    """`1 query and 2 builds`: neither named when there is none of it."""
    said = [f"{queries} {'query' if queries == 1 else 'queries'}"] if queries else []
    return " and ".join([*said, *([f"{builds} build{'' if builds == 1 else 's'}"] if builds else [])]) or "0 queries"


COMPARED_IN = (("usd", "usd_per_day"), ("bytes", "warehouse_bytes_per_day"), ("ms", "warehouse_ms_per_day"))


def costs_known(o: dict[str, Any]) -> dict[str, float]:
    """An option's day in each unit it is known in. Its bytes count only where cost is counted in them."""
    return {u: o[k] for u, k in COMPARED_IN
            if o.get(k) is not None and (u != "bytes" or o.get("cost_unit") == "bytes")}


def least_usd(o: dict[str, Any]) -> float:
    """The fewest dollars an option's day can cost: its price, or with none what its known parts cost (`usd_known_per_day`),
    since the rest adds to that and never takes from it."""
    return o["usd_per_day"] if o.get("usd_per_day") is not None else o.get("usd_known_per_day") or 0.0


def compared_in(a: dict[str, Any], b: dict[str, Any]) -> str | None:
    """The unit two options' costs are compared in: the first of dollars, bytes read and database time that both
    have. Dollars too when one has no price and its known part alone costs as much as the other."""
    x, y = costs_known(a), costs_known(b)
    if "usd" in x and least_usd(b) >= x["usd"] or "usd" in y and least_usd(a) >= y["usd"]:
        return "usd"
    return next((u for u, _ in COMPARED_IN if u in x and u in y), None)


def cost_order(options: list[dict[str, Any]]) -> list[int]:
    """Each option's place by cost, cheapest first; two equal costs share one.

    1. Options with a dollar cost are ordered by it.
    2. One with no price goes after every priced option that costs no more
       than its known part (least_usd): it cannot cost less than that.
    3. Past those, one with known bytes goes just before the first placed
       option that reads no fewer; with none, last so far.
    4. One with only its database time goes in the same way, by time.
    5. One with nothing known comes last, and `cheapest` is then not said.

    So known dollars are never overturned, an option whose cost is less known
    never changes the order of the better known ones, and none is placed for
    lacking a number, only by one it shares with the option it is put beside.
    Each option is put into a list that is already in order, by its own
    numbers alone, so the result is an order: no cycles, and the order they
    are given in never matters. With no price anywhere this is the fewest
    bytes, or the least time."""
    known = [costs_known(o) for o in options]
    places: list[list[int]] = []
    left = set(range(len(options)))
    for unit, _ in COMPARED_IN:
        mine = sorted(i for i in left if unit in known[i])
        left -= set(mine)
        # The priced places, and what each costs: they rise.
        priced = [(n, known[place[0]]["usd"]) for n, place in enumerate(places) if "usd" in known[place[0]]]
        costs = [usd for _, usd in priced]
        starts: dict[int, list[int]] = {}
        for i in mine:
            under = bisect.bisect_right(costs, least_usd(options[i])) if unit != "usd" else 0
            starts.setdefault(priced[under - 1][0] + 1 if under else 0, []).append(i)
        most = [max((known[i][unit] for i in place if unit in known[i]), default=-math.inf) for place in places]
        before: dict[tuple[int, float], list[int]] = {}
        joins: list[tuple[int, int]] = []
        # Walked from the end: `ahead` holds the places that read more than
        # every one between the start and them, the nearest last.
        ahead: list[int] = []
        neg: list[float] = []
        for start in range(len(places), -1, -1):
            if start < len(places):
                while neg and -neg[-1] <= most[start]:
                    neg.pop()
                    ahead.pop()
                neg.append(-most[start])
                ahead.append(start)
            for i in starts.get(start, []):
                x = known[i][unit]
                hit = bisect.bisect_right(neg, -x) - 1
                at = ahead[hit] if hit >= 0 else len(places)
                if hit >= 0 and most[at] == x:
                    joins.append((at, i))
                else:
                    before.setdefault((at, x), []).append(i)
        for at, i in joins:
            places[at].append(i)
        for (at, _x), its in sorted(before.items(), reverse=True):
            places.insert(at, its)
    if left:
        places.append(sorted(left))
    out = [0] * len(options)
    for n, place in enumerate(places):
        for i in place:
            out[i] = n
    return out


# The limits on a day's cost a person sets ([performance]), and what each is held against.
COST_LIMITS = ("max_usd_per_day", "max_cost_vs_baseline", "max_bytes_per_day")


def cost_checks(cost: dict[str, Any], obj: dict[str, Any], today: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Each cost limit that is set, held against one option's day. `cost` and
    `today` (the same for the model as it is) carry `usd_per_day`,
    `warehouse_bytes_per_day` and `warehouse_ms_per_day`, each with a `_low`
    and a `_high`, `lake` (whether the managed lake does any of the work) and
    `cost_method`.

    A dollar limit needs a dollar cost; where the warehouse's cost cannot be
    predicted it is `cannot be checked`, never met. A share of today's cost
    needs no price: with none it compares bytes, on a warehouse whose cost is
    counted in bytes, else the time the database works. Only the lake's work,
    which is in neither, then cannot be compared."""
    out: list[dict[str, Any]] = []

    def ends(c: dict[str, Any], key: str) -> tuple[float | None, float | None]:
        return tuple(c.get(f"{key}_{e}", c.get(key)) for e in ("low", "high"))  # type: ignore[return-value]

    def add(limit: str, value: float, low: float | None, high: float | None, words: str, fix: str) -> None:
        status = held(low, high, value)
        most = high if high is not None else low
        # Kept finite, since a share of a day that costs nothing is not and JSON has no infinity.
        out.append({"limit": limit, "value": obj[limit], "status": status,
                    "over_by": None if status == CANNOT_CHECK else min(1e9, max(0.0, (most or 0.0) / value - 1)),
                    "why": None if status == MEETS else f"{words}{fix if status == CANNOT_CHECK else ''}"})
    if cap := obj.get("max_usd_per_day"):
        low, high = ends(cost, "usd_per_day")
        said = usd_text(low, high)
        status = held(low, high, cap)
        method = str(cost.get("cost_unknown") or cost.get("cost_method") or "no price is set")
        add("max_usd_per_day", cap, low, high,
            {OVER: f"costs {said} a day, over max_usd_per_day ${cap:g}",
             MAY_BE_OVER: f"costs {said} a day, so it may be over max_usd_per_day ${cap:g}",
             CANNOT_CHECK: f"{UNPRICED}: max_usd_per_day ${cap:g} cannot be checked: its cost a day is "
                           + ("unknown" if low is None else said + ", and the most is unknown")}.get(status, ""),
            f" ({method}). " + ("Fix: bound its bytes with simulate --dry-run-bytes or [performance] source_bytes"
                                if low is not None else
                                ("Limit" if billing(obj) == "time" else
                                 "Set the prices it needs ([performance] usd_*, lake_usd_*), or limit")
                                + " bytes a day (max_bytes_per_day) or a share of today's cost (max_cost_vs_baseline)"))
    if share := obj.get("max_cost_vs_baseline"):
        base = today or {}
        keys = [("usd_per_day", usd_text)] if billing(obj) in ("bytes", "uptime") else []
        if not cost.get("lake"):
            keys.append(("warehouse_bytes_per_day", bytes_text) if cost.get("cost_unit") == "bytes"
                        else ("warehouse_ms_per_day", lambda a, b: f"{times_text(a, b)} of database time"))
        low = high = was = None
        text: Any = usd_text
        for key, text in keys:
            (low, high), was = ends(cost, key), ends(base, key)
            if low is not None and None not in was:
                break
            low = high = was = None
        # Like with like: the least against today's least, the most against today's most. Today's are one
        # number unless the warehouse bills while it runs.
        # Nothing against a day that costs nothing is within any share of it, and anything is over.
        def of(x: float, w: float) -> float:
            return x / w if w else 0.0 if not x else math.inf
        ratios = (of(low, was[0]), None if high is None else of(high, was[1])) if low is not None and was else (None, None)
        if ratios[1] is not None:
            ratios = (min(ratios), max(ratios))
        said = "" if low is None else f"costs {text(low, high)} a day against today's {text(*was)}"
        limit = f"max_cost_vs_baseline ({share:.0%} of today's cost)"
        status = held(*ratios, share)
        add("max_cost_vs_baseline", share, *ratios,
            {OVER: f"{said}, over {limit}", MAY_BE_OVER: f"{said}, so it may be over {limit}",
             CANNOT_CHECK: f"{UNPRICED}: {limit} cannot be checked: "
                           + (f"it {said}, and the most is unknown" if said else "its cost a day is unknown")
             }.get(status, ""),
            ". Fix: bound its bytes with simulate --dry-run-bytes or [performance] source_bytes" if said else
            f" ({cost.get('cost_unknown') or cost.get('cost_method') or 'no price is set'}). Set the prices it needs ([performance] usd_*, lake_usd_*)")
    if most := obj.get("max_bytes_per_day"):
        low, high = ends(cost, "warehouse_bytes_per_day")
        said = bytes_text(low, high)
        status = held(low, high, most)
        limit = f"max_bytes_per_day {bytes_text(most, most)}"
        add("max_bytes_per_day", most, low, high,
            {OVER: f"reads {said} a day, over {limit}", MAY_BE_OVER: f"reads {said} a day, so it may be over {limit}",
             CANNOT_CHECK: f"{limit} cannot be checked: it reads {said} a day"}.get(status, ""),
            ". Fix: bound its bytes with simulate --dry-run-bytes or [performance] source_bytes; a database that "
            "reports no bytes can only be limited by time (max_cost_vs_baseline)")
    return out


def unmeasured_large(table: dict[str, Any], rows: list[dict[str, Any]], obj: dict[str, Any]) -> bool:
    """Would every query this table answers be forecast with nothing to go
    on: a large rollup, or a stored copy whose rows or read speed here are
    not known, that no replay measured? Such a table is shown as an option but never chosen by
    the search: its read time is a guess with a band up to 30 times live."""
    small = obj.get("small_table_rows") or SMALL_TABLE_ROWS
    if table.get("kind") == "rollup" and table.get("rows") is None and not table.get("rows_count_failed"):
        return False
    if table.get("rows") is not None and table["rows"] <= small:
        return False
    if (table.get("kind") in STORED_KINDS and table.get("rows") is not None
            and any(read_speed_known(r, obj) for r in rows or [{}])):
        return False    # forecast from its size and a read speed measured here
    return not any(measured_here(m, table) for r in rows for m in measurements(obj, r))
