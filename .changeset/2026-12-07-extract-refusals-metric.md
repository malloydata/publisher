---
"@malloy-publisher/server": patch
---

A query an extract refuses at serve time is counted

**[new] `publisher_extract_refusals_total{reason}` counts the queries an extract would answer that are refused at serve time.** `reason` is `awaiting_build`, `expired` or `refused` (the extract's state; the query answers 409) or `refinement`, `timezone` or `sql` (what the query asked of the extract's copy; 400). These refusals were visible only as HTTP statuses. Responses are unchanged.
