---
"@malloy-publisher/server": minor
---

A bare tag named for a route fails the load in a view's or query's stage too

**[breaking] Stricter.** A bare tag that opens with a word Publisher owns as a route (`# doc …`, `# test …`, `# dbt …`, `# preaggregate …`, `# materialize …`) fails the load on a source, a field, a view or a query statement, because it is a render tag nothing reads. Written above a field inside a view's or a query's stage (`view: v is { # doc x  group_by: a }`), it was not checked and loaded. It now fails there with the same code it has anywhere else (`doc-invalid`, `test-invalid`, `dbt-retired`, `rollup-invalid`, `materialize-invalid`). A renderer tag on a stage's field (`# column { width=3 }`, `# bar_chart`) is unchanged. To upgrade: rename the tag, or write the bracketed route it was reaching for (`#(doc) …`).
