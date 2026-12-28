---
section: authors
breaking: no
situation: A source declared `freshness.fallback="refuse"`, by its own line or by the package's default, in a package whose stored tables the server cannot plan (warning `build-plan-unavailable`)
before: a query on it is answered live, although the documentation promised a refusal
after: it is refused with 409 `load-table-unbuilt`, as one whose table is not built yet. So is every query on a source that has such a rollup, stored view or stored query. A stored query straight over a table or an SQL text is refused when it is run by its name; sent as text (`run: <its name>`) it still answers live while the tables cannot be planned
action: repair the cause that the warning names, and publish the package again
check: Find packages with a `build-plan-unavailable` warning that declare `freshness.fallback="refuse"`.
---
