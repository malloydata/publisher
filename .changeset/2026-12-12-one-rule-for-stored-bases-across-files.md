---
"@malloy-publisher/server": minor
---

One rule for stored bases across files

**[breaking] Stricter: each of these is now refused or left unplanned, and answered live.** None is ever recomputed from the warehouse where a stored table should be read, or read from the wrong table.

- **A stored base reached only through another file's import.** A persisted view, named query or rollup reads a stored base's table only when its own model imports the base's file. One that reaches the base through another file's refinement or join (`m.malloy` imports `b.malloy`, which extends `orders` from `a.malloy`) is refused, `upstream_table_unusable` ("only through another file's import"), however many files are between. That now applies to `#@ persist` too, which 0.24.x read through the files between, and to a rollup over a `#(materialize)` base, which 0.24.x built from its base's definition. A downstream that reads a base both through its own import and through another file's refinement is refused too. To read the table, declare the refinement in the downstream's own model, over its own import of the base's file.
- **A stored source its file's `export { … }` list leaves out.** Refused, `generated_build_failed`, with a `materialize-not-built` warning naming the list. An extension built over it is refused. Add the source to the list.
- **A stored source under a dot-directory** (`.shared/…`). It is in no model list, so it is not planned: a `materialize-not-built` warning, and the source is answered live. An extension, persisted view, named query or rollup over it is refused, however many files are between; a query-shaped source over it is built from the warehouse. Its lines are still validated: a malformed one, such as both `#@ persist` and `#(materialize)` on one source, fails the load (`materialize-invalid`). Move the file out of the dot-directory to store it.

**May rebuild once:** a stored source that shares its build (the same build SQL, another `name=`) with a source now refused or left unplanned (a keyed `#@ persist` extension that inherits a given-reading `where:`, a source its file's export list leaves out, one under a dot-directory) may move to its own address and rebuild once. Its answers do not change. The `fold_siblings_unplanned` plan-finding code is removed, and with it that value of the `code` label of `publisher_materialization_plan_findings_total`.

**Migration.** [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md) lists each case and what to do.
