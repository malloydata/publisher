---
"@malloy-publisher/server": patch
---

A source declared `freshness.fallback=refuse` is not answered live when the package's stored tables could not be planned (#3278)

When the server could not plan any of a package's stored tables (warning `build-plan-unavailable`), it answered every one of its sources live, also one whose author asked that it never is. Such a source is now refused with 409 `load-table-unbuilt`, as before its first build. A rollup, a stored view or a stored query declared so, by its own line or by the package's default, holds its whole source until the tables can be planned. A stored query straight over a table or SQL text is refused when it is run by its name; its text sent as an ad-hoc query is still answered live.
