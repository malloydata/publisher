---
section: operators
breaking: yes
situation: A column changes in a BigQuery, Snowflake, Databricks or MotherDuck table, or on any other connection that is neither `duckdb` nor `postgres`, while a version that reads it is loaded
before: the change is found by the check after the next load, reload or edit of the connection, or by the sweep where `inputs.recheckSweepSeconds` is set
after: the change can go unnoticed until the package is loaded again, its connection is edited or a build reads the table: the age of the last check starts another only on `duckdb` and `postgres`. Until then a query can fail with the database's own error, or answer other rows after a change of type. `inputs.recheckSweepSeconds` is still accepted and does nothing; a line in the log says so
action: after you change such a table, call `POST …/versions/{v}/checks` with `{"mode":"refused"}`, or do so on a cadence of your own; it can start a warehouse
check: Find published versions that read a database other than DuckDB and Postgres, and plan a check after each change of a table there.
---
