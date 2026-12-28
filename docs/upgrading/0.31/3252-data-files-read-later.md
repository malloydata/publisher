---
section: operators
breaking: yes
situation: A client that lists a package's data files (`GET …/packages/{pkg}/databases`), and a dashboard or an alert on `publisher_duckdb_sandbox_opens_total{trigger="read_databases"}`
before: each load of a package opened its DuckDB sandbox to read its `.parquet`, `.csv` and `.xlsx` files, and counted there
after: a load does not read them, so it opens no sandbox and counts nothing. They are read, and counted, when a request first lists the package's data files, whose first answer therefore takes longer
action: give the first listing after a load more time where a package has large data files. Do not read the counter as a number of loads; `malloy_package_load_duration` counts those
---
