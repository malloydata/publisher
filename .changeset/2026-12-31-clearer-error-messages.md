---
"@malloy-publisher/server": patch
---

Clearer error messages for a rejected login, a missing BigQuery dataset, a refused `~`, a stored day in a query's time zone, and three texts of the store

- A connection whose database rejects its login is one compile problem that names the connection and says to check its credentials. Before, every table and SQL text read through it was a problem of its own in the driver's words, followed by a `'x' is not defined` and a `Cannot export 'x'` problem for each name.
- A build whose query reads a BigQuery dataset that is not in the job's location (`Not found: Dataset … was not found in location …`) now answers `retryable: false`. A missing table is left as it was.
- Where a MotherDuck connection refuses `~` in a version's SQL, the `load-check-incomplete` finding says so and what to write in its place.
- A stored source whose every column is a time truncation in its query's time zone answers live, as before, and its warning now gives the time zone as the reason, not a cast.
- A store on Postgres that cannot be used is called the Postgres store, not `publisher.db`; an unreadable stored secret is logged without repeating itself and without the row's id in the text; a failed store migration names the migration, and a view of your own that a drop was refused for.

No code or status changes. [docs/upgrading/0.33](docs/upgrading/0.33) names each changed text for a host that matches on one.
