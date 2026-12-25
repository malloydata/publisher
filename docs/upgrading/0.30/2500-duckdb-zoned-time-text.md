---
section: authors
breaking: yes
situation: A time with a zone, cast to text and compared with a text that is not a full time, on a DuckDB source, such as `tz::string > '2024-03'` in Malloy or `tz::varchar <> 'x'` in SQL
before: DuckDB 1.5.5 tries to read the text as a time. It cannot, so the comparison is `NULL` and matches no row
after: The two are compared as text, so rows that did not match now match, and a filter or an access rule can let more rows through. This is so for `>`, `<`, `>=`, `<=` and `between`, and for `<>` in hand-written SQL. `=`, Malloy's `!=`, a comparison with a full time such as `'2024-06-01 00:00:00+00'`, and columns of any other type are the same as before
action: compare the time itself, which gives the same answer on both releases: `tz >= @2024-03-01 00:00:00[UTC]` in Malloy, `tz >= timestamptz '2024-03-01 00:00:00+00'` in SQL
check: Search your models, saved queries and reports on DuckDB sources for a time with a zone cast to text (`::string`, `::varchar`), above all in a `where:` or an access rule. `--check` does not find it.
---
