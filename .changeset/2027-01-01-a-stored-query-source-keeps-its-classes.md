---
"@malloy-publisher/server": patch
---

A stored source that is written as a query answers from its table when its fields infer their `#(classification)`

A source such as `source: orders is raw -> { select: * }` has the classes of the fields that it selects. When it had `#(materialize)`, most queries over it were still answered by the database after the build, with `SERVED_COPY` as the reason, and some queries on a source with `#(carries)` answered 400 (`has no #(classification) on the list`) until the table was gone. The same held for a computed output with no class of its own. The stored table now has the same classes as the source, so it answers.

**What to do:** nothing. No table is built again. If you wrote a class on each output only to have the table used, you can keep it or remove it.
