---
"@malloy-publisher/server": patch
---

A package that declares extracts no longer logs a string-capability warning on every load

Loading a package that declares extracts logged `Could not read how some sources compare strings;
comparisons over them answer live` with `extract_sql_refused` on its managed connection, every time.
Nothing was wrong: the read sent two catalog statements to the package's extract-bound connection,
which refuses every statement but a read of its own extracts. It now sends none there, so the
warning is gone; what a query is served from is unchanged.
