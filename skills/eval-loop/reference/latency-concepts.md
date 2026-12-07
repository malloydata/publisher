# Latency: the goal and when a change counts

Read `../workflows/concepts.md` first; this file uses its words.


**The goal is lower latency for every query a person runs, with every answer
unchanged.** Three numbers say it, each query counted as often as the
workload runs it: the typical query (p50), the slowest 5% (p95), and the
share of runs over 1 second (`slow_query_ms`). The simulator lowers the share
over 1 second first, then the p95, then the p50.

**Build time is a limit, not a cost to net against the time saved.** A table
is built once a day and serves every run of every query it answers. A
customer runs a query 50, 100 or 1,000 times a day, so one long daily build
that saves 2 seconds a run is exactly the trade to make. Never reject an
option because its builds take longer than the time it saved in one replay:
a demo's workload ran each query once, and that count says nothing about how
often a customer will. The two limits are:

- **Refresh cadence**: daily unless the instruction says otherwise; hourly is
  allowed (`max_staleness_hours = 24`, or `1`).
- **Build budget**: all the builds of a day take at most one hour of
  warehouse time (`max_build_ms_per_day = 3600000`), unless the instruction
  sets another.

An option is a go when it is forecast to make at least one query faster by
more than its noise band, changes no answer, and fits the two limits. How
often a query ran only orders what to fix first. Between two options equally
fast, the one with fewer tables wins. An instruction may add a dollar limit
(`max_usd_per_day`, `max_cost_vs_baseline`) or ask for another objective
(`objective = "weighted_ms"` or `"p95_ms"`). All of it is written into the
set's `eval.toml` under `[performance]` before simulating.

**What may be built.** Annotations only; the model's shape stays as it is:

- **A stored copy of a source** (the preferred candidate): the same source,
  read from storage. Serving from storage instead of the warehouse is the
  point of the loop, and a stored copy is the only table that answers a
  distinct count. Prefer the smallest set of stored sources that moves the
  slow queries. A query that reads another source through a join is answered
  from storage only when that source is stored too.
- **A rollup**, where the queries' measures can be added up.

Never stop at "no rollup can answer these queries": score the stored copies.

**What every option reports**: each query's predicted time before and after,
the p50 and p95 before and after, the build time of one refresh, the refresh
cadence, the day's build time against the budget, and the stored size.

**How a stored copy's time is known.** Publisher cannot simulate a read of a
stored source: its dry run says whether the table would build and serve, and
how large it would be, never how long a query on it takes or how long its
build runs. An editable copy cannot build one either. So the simulator
estimates: a copy of at most a million rows answers in `table_read_ms`; a
larger one in its rows over a measured read speed
(`stored_scan_rows_per_second`, and `stored_distinct_rows_per_second` for a
distinct count, which reads far slower), within 4 times either way. The
defaults are what one stored copy measured; set both from this target's own
confirm replay once there is one. Count each source's rows first
(`simulate --count-rows`): a copy whose rows are not known is never chosen.

- **Same answers** is a hard rule: a candidate whose replay changed any rows
  is refused, however fast.
- **Same answers means on the same data.** A stored table holds its source as
  of its last build, so compare the candidate and the baseline on the same
  data: replay both at the same time, right after a refresh, or compare with
  a baseline taken when the table was built. Rows that differ because the
  source's data moved since are not a changed answer: never reject a
  candidate for that. Each replay counts the rows of every source it read;
  when the two replays' counts differ for a source, a query on it with
  different rows is reported as **data moved**: undecided, neither refused
  nor confirmed, until both are replayed on the same data. When the counts
  are equal and the rows differ, the answer changed, and the candidate is
  refused. A count that could not be read is not assumed to have moved.
- **Noise is measured, not assumed.** Each query is replayed 3 times cold; the
  spread is its band. A change smaller than the band is "within noise".
- **Compare like with like.** A confirm run counts only against a baseline
  replayed the same way (cold, same workload, same repeats).
- Every number says how it is known: **exact** (counted), **predicted**
  (estimated by the simulator) or **not knowable** here.

