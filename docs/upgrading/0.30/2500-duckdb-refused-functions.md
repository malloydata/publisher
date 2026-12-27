---
section: authors
breaking: yes
situation: Raw SQL on a DuckDB, DuckLake or MotherDuck connection (`sqlQuery`, `.sql()`, `sql_number()` and its siblings) that calls a function whose name starts with `s3_`, `s3tables_`, `aws_`, `__aws__` or `cloudformation_`, or that holds one of [these names](#duckdb-function-names-raw-sql-may-not-use). DuckDB 2.0.1 has functions of its own with such names; on 0.29.x it is most likely a macro, a column or another name of your own
before: accepted
after: a package whose model does so does not load, and the error names the file and the function; raw SQL you send answers an error that says it may not name the function. A table or column whose name starts with `s3_` or another of these prefixes still reads, and so does a file path that starts with `s3://`
action: give your macro or column another name
check: Run 0.30.0's `--check --config <file>`: it names each package, file and function.
---

### DuckDB function names raw SQL may not use

These are new in 0.30.0. Raw SQL may not hold one of them anywhere in its text, also not in a comment or
a string:

- `duckdb_secret_type_parameters`, `duckdb_aws_session_id`, `duckdb_extension_repositories`,
  `duckdb_eviction_queues`, `duckdb_external_resources`, `duckdb_external_resource_types`,
  `duckdb_grammar_extensions`, `duckdb_live_query_metrics`, `duckdb_available_metrics`
- `postgres_pin_connection`, `postgres_close_pinned_connection`, `postgres_clear_cache`
- `add_grammar_extension`, `remove_grammar_extension`
- `create_external_resource`, `register_external_resource`, `register_external_resource_type`,
  `destroy_external_resource`, `deregister_external_resource`
