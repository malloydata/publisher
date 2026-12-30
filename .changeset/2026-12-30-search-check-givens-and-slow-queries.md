---
"@malloy-publisher/skills": patch
---

The small evaluation loop asks as a caller, guards search, and times slow queries

- A question can hold `givens`, the values its caller has, such as a region. The loop sends them with every search and query of that question, and with its golden's query. The answering agent is told that the caller is set, and neither the names nor the values. A changed caller makes a new golden version. **What to do:** rows of an earlier version are refused, so start with a new rows folder.
- `[speed] givens` holds the values to time queries with when a log names a query's givens and not their values. A query that still lacks one is left out, counted and named.
- `search_check.py` checks search on its own: written searches in, scores out, no agent. `run` scores a file of searches and `compare` sets two runs side by side. `reference/search-check.md` describes it.
- An answer edit that makes search lose a field it returned on every try before is asked again, and when the loss holds it waits for a person. The end summary says which search misses came with a wrong answer and which with a right one.
- A speed run times the slowest queries of the log beside those run most, and says why it took each. `workload_from_logs.py` writes the logged time as `loggedMs`. A log with no times is read as before.
- The `storefront-tour` example set is in the format this loop reads, and `storefront-retrieval` is a file for `search_check.py`.
