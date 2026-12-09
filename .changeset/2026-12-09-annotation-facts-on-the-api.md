---
"@malloy-publisher/server": patch
---

The API reports what Publisher reads from a model's annotations, so a host need not parse them

**[new] Annotation facts on the API.** New response fields only; nothing is removed or changed.

- `GET …/models/{path}`: each source carries `materialization` (`origin` `persist`, `materialize` or `extract`, and `refresh` `full` or `incremental`), how the build plan stores the source, read from the plan entry of the file that declares it (an imported source included) and absent when the plan stores no table for it. It is planned storage, not a promise that a query reads the table: a table not built yet, or stale past its window with a live fallback, is answered live while the plan still stores the source. What actually answers is the source's serve verdict (`serves` and `servePath` on `GET …/packages/{pkg}/status`). And `annotatedFields`, each `#(index)` dimension's `indexPolicy` (`refresh`, `freshness.window`, `freshness.fallback`), a joined dimension by its join-qualified path, and each measure's `rollups` (`grain`), one per rollup the plan builds. An extract refused for a finding, and a stored source over an extract's reader, report `origin: extract`, since neither is answered live. While the build plan is unavailable or still being planned, a model read omits `materialization` and `rollups` rather than waiting on the plan.
- `GET …/entities`: an `#(index)` dimension's `indexPolicy`, present whether or not its `indexFingerprint` compiled.
- `into` (`connection`, `table`) on every extract finding that has a declared target: `ExtractFinding` on a plan's refused source, a run's failure and `/status`, and a load's `extractFindings` (`ExtractDeclarationFinding`).

See [docs/api-overview.md](https://github.com/malloydata/publisher/blob/main/docs/api-overview.md) and [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#findings).
