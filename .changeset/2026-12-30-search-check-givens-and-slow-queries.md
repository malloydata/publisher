---
"@malloy-publisher/skills": patch
---

The small evaluation loop asks as a caller, guards search, and times slow queries

- A question can hold `givens`, the values its caller has, such as a region. The loop sends them with every search and query of that question, and with its golden's query. The answering agent is told that the caller is set, and neither the names nor the values. A changed caller makes a new golden version.
- Rows saved by an earlier version are read. A column this version does not know is left out, and one the rows lack is empty. `rows.duckdb` is made again from the saved parquet files, and the old one is kept as `rows.duckdb.before`. When rows are only in `rows.duckdb`, the loop still stops. **What to do** then: start with a new rows folder.
- `[speed] givens` holds the values to time queries with when a log names a query's givens and not their values. A query that still lacks one is left out, counted and named.
- `search_check.py` checks search on its own: written searches in, scores out, no agent. `run` scores a file of searches and `compare` sets two runs side by side. `reference/search-check.md` describes it.
- An answer edit that makes search lose a field it returned on every try before is asked again, and when the loss holds it waits for a person. The end summary says which search misses came with a wrong answer and which with a right one.
- A speed run times the slowest queries of the log beside those run most, and says why it took each. `workload_from_logs.py` writes the logged time as `loggedMs`. A log with no times is read as before.
- A speed run has a goal: `[speed] goal = "faster"`, which it is when not set, or `"cost"`, which recommends and keeps the tables that make a day of the queries cost less, builds and storage counted. `next` shows a day's cost now and with each table. It says what is not counted, and why a costly query has no table. The results page names the table that lowers the cost most.
- A run on BigQuery with no price set uses its list price, and says so. Until now such a run showed no cost. Other warehouses need `usd_per_tib` or `usd_per_compute_hour` in `loop.toml`. The results page counts at least 10 MiB for each query that reads data.
- The loop says of each needed field that did not come back whether no search asked for it or search did not return it.
- `malloy-analysis` tells an agent to search for the question's own words first. The loop's answering agent now reads that guide before it searches, so scores from before this version are not comparable with scores after it.
- The `storefront-tour` example set is in the format this loop reads, and `storefront-retrieval` is a file for `search_check.py`.
