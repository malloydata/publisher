---
"@malloy-publisher/server": minor
---

`#(pipeline)` is reserved for dbt and dlt; `#(dbt)` and `#(ingest)` are retired

**[breaking] A note on `#(dbt)` or `#(ingest)` now fails the load.** Both were reserved routes that nothing read, so a bracketed note on one was not checked and the package loaded. dbt and dlt now share one route, `#(pipeline)`, each tool by its own key (`dbt=…`, `dlt=…`, designed later). A note on `#(dbt)` fails as `dbt-retired` and one on `#(ingest)` as `ingest-retired`, wherever it is written and in any case (`#(DBT)`), with the rewrite `#(pipeline) dbt=…` or `#(pipeline) dlt=…`. A near miss of either (`#(dbtt)`) warns, pointing at `#(pipeline)`. A bare tag opening with either word (`# dbt …`, `## ingest …`) fails with the same code, where it was `dbt-invalid` or `ingest-invalid`. `#(pipeline)` is reserved as `#(dbt)` was: nothing reads it, a bracketed note on it is not checked, a near miss (`#(pipline)`) warns, and a bare `# pipeline …` tag, which loaded before, now fails as `pipeline-invalid`, like a bare tag named for any owned route.

**What to do.** Nothing read either route, so a note on one did nothing: remove it, or write it on `#(pipeline)`, which nothing reads yet either. Rename a bare tag that opens with `dbt`, `ingest` or `pipeline`. See [docs/annotation-reference.md](https://github.com/malloydata/publisher/blob/main/docs/annotation-reference.md#pipeline) and [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md#1-package-authors-models).
