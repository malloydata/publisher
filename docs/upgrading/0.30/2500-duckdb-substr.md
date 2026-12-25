---
section: authors
breaking: yes
situation: `substr(s, start, length)` on a DuckDB source, in Malloy or in hand-written SQL, with a negative `start` that goes back further than the text is long, such as `substr(s, -2, 1)` of `b`
before: it depends on where the text is stored. In a column of a DuckDB table with ASCII text only, the length counts from the first character, so the answer is `b`. In a file, or in a column with other text, it counts from the position before the text, so the answer is empty
after: It counts from the position before the text for every source, so the answer is empty, or shorter than before: `substr(s, -5, 3)` of `abc` is `a`, not `abc`. A filter or an access rule over such a value can let other rows through. `substr(s, -2)`, with no length, is the same as before
action: to count from the first character for every source and on both releases, write `substr(s, greatest(-2, -length(s)), 1)`
check: Search your models, saved queries and reports on DuckDB sources for `substr(` with a negative second argument, and your SQL for `substring(` too. `--check` does not find it.
---
