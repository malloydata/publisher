---
"@malloy-publisher/server": patch
---

A later stage's filter on a number a persisted view stored is served from the view's table

**[fix] A later stage's filter on a number a persisted view or named query computed from a string is served from its table again (0.26.1, #2642).** For example, a persisted `view: by_len is { group_by: category, l is length(category); aggregate: c }`, then `run: src -> by_len -> { where: l = 5; select: category, l, c }`. The check of what a result orders followed `l` back across the stored stage into `length(category)` and counted `category` as ordered, although the view's table already holds `l` and the read compares no string. Over a source whose `category` does not compare as bytes (a case-insensitive or locale collation), the query was answered live. A stored stage's output is now read by its own type: a stored number compares no string. Answers do not change; they come from the view's table instead of the warehouse. Still judged as before: a later stage's use of a stored string (`where: category > 'b'`, `where: length(category) > 3`, `group_by: category`), and a value a stage evaluated when the table is read computes from one. **What to do:** nothing.
