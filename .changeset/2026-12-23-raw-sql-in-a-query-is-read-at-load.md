---
"@malloy-publisher/server": patch
---

Raw SQL in a query is read at load as it is in a dimension

A raw SQL expression (`sql_number()`, `sql_string()` and their siblings) written directly in a query, a given's default or a notebook cell now follows the rules one in a dimension already follows on a DuckDB or DuckLake connection. A package that holds one those rules refuse no longer loads, whether or not the query is ever run, and the error names the file and the expression.

**What to do:**

- **If a package no longer loads,** change the expression the error names. `--check --config <file>` checks every package before you upgrade a server.
- **A minus directly before an argument in a query,** such as `sql_number("${a}-${b}")`, needs a space (`"${a} - ${b}"`) or brackets. The package still loads, with the warning `raw-sql-minus-before-argument`, which names the file and the line; on a `managed` DuckLake connection it does not load.
- **Raw SQL that ends in a `--` comment,** in a dimension too, needs the comment removed or a line break after it. Text that is not an expression on its own, such as `"distinct n"`, no longer loads either.
- **A given whose default is another database's SQL** must move to a file that reads no DuckDB source, itself or through an import. On an ordinary DuckDB connection the error names the given.

A raw SQL expression that ends with an argument, such as `"1 + ${n}"`, now loads on a `managed` DuckLake connection, in a dimension too.
