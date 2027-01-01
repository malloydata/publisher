---
"@malloy-publisher/server": patch
---

A version whose connection became another kind of database is refused until it is published again

**[breaking] A published version whose connection became another kind of database is refused until it is published again, also with `refuseOnDrift` off and under `inputs.policy` `host`.** A query, a report tile or a build of a source that reads that connection answers 409 `SOURCE_REFUSED`, as it does by default, and `/status` lists the source under `degraded`. Sources on other connections answer as before, and so does a connection whose new type is the same kind of database, such as DuckLake in place of DuckDB.

**What to do.** Publish a new version of the package, or set the connection back to the kind of database that the version was published on; it then answers again with no reload.
