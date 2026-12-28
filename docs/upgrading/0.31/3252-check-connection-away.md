---
section: authors
breaking: no
situation: A `--check` of a package whose database does not answer (a refused or timed-out connection)
before: the package is left out, and the check can pass with `PUBLISHER_CHECK_OK` and `load_errors=0`
after: the check prints the cause and ends with `PUBLISHER_CHECK_FAILED` and exit code 1. For a package that is refused for a table or a SQL text it reads, it prints the refusal and its code (`load-table-missing`, `load-sql-refused`) beside the compile error with its line
action: run the check where its databases can be reached
---
