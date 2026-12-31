---
"@malloy-publisher/server": patch
---

Clearer error messages for a missing BigQuery dataset, a refused `~`, a stored day in a query's time zone, and three texts of the store

- A build whose query reads a BigQuery dataset that is not in the job's location (`Not found: Dataset … was not found in location …`) now answers `retryable: false`, where a table's build answered none and an `#(extract)`'s answered `true`. A scheduled run that failed only so is no longer fired once more. A missing table is left as it was.
- Where a MotherDuck connection refuses `~` in a version's SQL, the `load-check-incomplete` finding says so and what to write in its place.
- A stored source whose every column is a time truncation in its query's time zone answers live, as before, and its warning now gives the time zone as the reason, not a cast.
- A store on Postgres that cannot be used is called the Postgres store, not `publisher.db`; an unreadable stored secret is logged without repeating itself and without the row's id in the text; a failed store migration names the migration, and a view of your own that a drop was refused for.

No status, `reason` or code changes. [docs/upgrading/0.33](docs/upgrading/0.33) names each changed text and value for a host that matches on one.
