---
"@malloy-publisher/server": patch
"@malloy-publisher/sdk": patch
---

A report's "Rows behind this value" no longer shows a field's definition, and finds the rows it used to miss

**[fix] A query result's drill metadata no longer carries a computed dimension's definition.** Every result the server sends names, for each dimension, the code a client filters its rows by (`drill_expression.code`). For a computed dimension of the query's own source, such as `has_discount is discount_code is not null`, that code was the declaration itself, so every viewer of a report was sent how the field is computed, references to `private:` columns included, and the dialog's footer and error text showed it; the rows query then failed with `'discount_code' is private`. The server now writes the field's back-quoted name (`` `has_discount` ``), which the source resolves with its own access. A field a view defines itself keeps its text, unless it reads a `private:` or `internal:` field of the source: then the text is withheld and its values offer no rows (they failed to compile before). The SDK also back-quotes a column named with a reserved word (`` `timestamp` ``), which failed to compile, and matches a raw timestamp as the range to the next millisecond, since the database may hold more digits than the result carries (`22:01:22.100438` against `.100`), where `=` returned no rows. This is the drill metadata only: the result's `sql`, which the full response shape carries, is the compiled query and still reads the columns the field is computed from; it is not changed here. **Who is affected:** report viewers, and anyone reading `drill_expression.code` from a result. **What to do:** nothing; a package's `x is x` workaround in a view keeps working and can be removed.

Fixes #2043
