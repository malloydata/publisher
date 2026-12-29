# The cost model

What a day of queries and builds costs, where each table is priced, and what
the tables saved. `scripts/costmodel.py` holds the rules; `simulate` and the
history model use the same ones.

## What a day costs

`[performance] warehouse_billing` says how the source
warehouse bills, and `simulate` prices each option to match:

| Billing | Warehouses | What it costs | Set |
|---|---|---|---|
| `bytes` | BigQuery on demand | Bytes scanned, at least 10 MiB a query and a table it reads; a cached run is free; a query that reports no bytes leaves the day's cost unknown, never $0 | `usd_per_tib_scanned` (6.25), `min_bytes_per_query`. `usd_per_tb_scanned` is per 10^12 bytes; set one, not both. `free_tib_per_month` (1 on BigQuery) only when this workload is all the billing account runs |
| `time` | BigQuery editions, MotherDuck Pulse | Not predicted in dollars: it bills the slots or compute units a query uses, which do not follow from how long it runs. The bytes and the database time are given instead | nothing |
| `uptime` | Snowflake, Databricks SQL, a MotherDuck instance | Seconds the warehouse runs: each resume bills at least a minute, and it stays up until it suspends | `usd_per_compute_hour` (credits an hour times the credit price), `auto_suspend_seconds`, `min_resume_seconds`, `active_hours_per_day` |
| `fixed` | Postgres, MySQL, SQL Server, self-hosted Trino | Nothing a query; report the load it takes off, in ms | nothing |

On a warehouse billed by `uptime`, a table saves money only when it lets the
warehouse stay suspended: moving one query out of a busy hour saves nothing,
and moving the only query in an idle hour saves the whole wake-up. An
always-on warehouse saves nothing until someone shrinks it. The managed lake
bills `lake_usd_per_compute_hour` while it answers from or writes a table it
stores, and `lake_usd_per_gb_month` for storage; a query the warehouse
answers costs nothing in the lake. Each table is priced where it lives: a
rollup or a stored copy in the warehouse, an extract in the lake. `cache_hit_rate = { dashboard = 0.2 }`
says what share of a tag's runs the warehouse's result cache answers: free,
in `cache_ms`.

## The range of a day

Before a build, some numbers are only known between two ends, and each option
carries both (`*_low`, `*_high` in `options.json`):

| Part | Low | High |
|---|---|---|
| A query still answered live | what it reported | the same |
| A read of a stored table (`bytes`) | the 10 MiB minimum | the whole table: its size, or its rows at 16 bytes a column |
| A build (`bytes`) | the largest query on its source, or that it replaces | the size of what it reads (`source_bytes`); none known, no high |
| A build that a check measured or a dry run sized (`reference/bytes.md`) | that number | the same |
| A day on a warehouse billed by `uptime` | it already runs for others: the seconds the work takes | it runs for nothing else: every run wakes it until it suspends |

A replay of the built table replaces a read's range with what it reported. On
`uptime`, the high end reads when the runs really started
(`workload_from_logs.py --run-times`): ten in one minute are one wake-up. A
table in the same warehouse does not lower it by itself, since reading it
wakes the warehouse too.

**Limits** (`max_usd_per_day`, `max_bytes_per_day`, `max_cost_vs_baseline`)
are held against the high end. A range that crosses one "may be over" it, and
an unknown "cannot be checked": neither is a pass. `max_cost_vs_baseline`
needs no price: without one it compares bytes, or the time the database works
where no bytes are billed.

**When a table pays for its builds.** One build costs what so many reads save:
the build over (one live run less one read of the table), in bytes or in time.
Each option's `break_even` gives that number for each table, low to high,
beside the reads between two refreshes that the log shows. The runs must come
from a log (`logged` on the workload's lines): counts somebody typed say
"cannot say". It is reported and never a reason to refuse a table: a table
that is faster and costs more is still the pick, and the report says so.

## Extracts

`simulate` proposes an extract of each source the live queries read when
`serving` is `lake` or `either`, never under `warehouse`. The checks an
extract must pass are in `latency-concepts.md`. For pricing: the copy holds
the columns the workload's queries read, traced through the model, plus the
columns joins match on (an estimate read off the model's text), and its
builds a day come from `freshness.window`, set to `max_staleness_hours`.

Each option reports `queries_failing` and `queries_served_live`, BigQuery bytes a day for queries and builds (`live_bytes_per_day`, `build_bytes_per_day`), `lake_compute_seconds_per_day`, and `scan_ratio`: the bytes scanned a day over the baseline's.

How a byte count is known before a query runs, and how to check the reported counts against BigQuery's own record: `reference/bytes.md`.
