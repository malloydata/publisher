---
"@malloy-publisher/skills": patch
---

Eval skills: every speed option says what it costs, and you can limit it

- A latency run now says, for today and for each option, what a day costs: bytes read, database time, and dollars where there is a price. Before a build the number is a range, and the report says what makes it wide.
- For each table it says how many reads pay for one build, beside how many the log shows between refreshes. That is information, never a reason to drop a table.
- New limits in `[performance]`: `max_bytes_per_day`, for when you do not know your price, and `free_tib_per_month`. `max_cost_vs_baseline = 1.0` ("no more than today") no longer needs a price.
- A limit that cannot be checked is never counted as met. When no option fits your limits, the report says which limit stopped each one and shows the closest.
- Warehouses billed by slots or compute units (BigQuery editions, MotherDuck Pulse) no longer get a dollar estimate, because it cannot be worked out from how long a query runs.
- `simulate --check` prints the day's bytes and database time as predicted and as measured, for the queries still live, the reads of the tables and the builds. The history app shows an option's bytes a day beside today's, and whether its reads pay for its refreshes.
- The cheapest option is the fewest dollars. One with no price is compared by bytes read, or by database time, and the report says which; when nothing says what an option costs, no cheapest is named.
- `R end` says how many bytes the run's own replays read.
