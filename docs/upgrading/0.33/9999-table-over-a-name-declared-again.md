---
section: authors
breaking: yes
situation: A `#(materialize)` source, view or query that says `freshness.fallback="refuse"` and is built from another stored source's table, where it leaves out or renames one of that source's names, declares it again (`except: a`, then `dimension: a is ...`), and reads a stored field that reads that name
before: up to 0.32.7 it is built, and can hold that field as it was before the name was declared again. From 0.32.8 it is not built, with the warning `upstream_table_unusable`, and its queries run live
after: it is not built, and its queries answer `409 SOURCE_REFUSED`, as for every table that can never be built. Where it is an extension of the stored source, that source's table still answers the queries that it can. Each stored table that reads it and says `refuse` too answers 409 as well. With `freshness.fallback="live"`, the default, they run live. What 0.33.0 does not change: a `#(rollup)` like this is not built either, and its queries, as every other query that the stored source's own good table cannot answer, run live, also under `refuse`
action: declare the field that the warning names again too, in the same extension (for `dimension: b is a + 1`, add `b` to the `except:` and declare `b` again), or give the new definition a name of its own, and the table is built. Or set `freshness.fallback="live"`. For a table that is refused because another one is, the warning names that other one: change it there
check: Look for `*-not-built` warnings with `upstream_table_unusable` and "declared again" in each package's `warnings`: 0.32.8 already reports them, and each names the field to change.
---
