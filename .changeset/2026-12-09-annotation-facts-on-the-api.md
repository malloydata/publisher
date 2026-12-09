---
"@malloy-publisher/server": patch
---

The API reports what Publisher reads from a model's annotations, so a host need not parse them

**[new] Annotation facts on the API.** New response fields only; nothing is removed or changed.

- `GET …/models/{path}`: each source carries `materialization` (`origin` `persist`, `materialize` or `extract`, and `refresh` `full` or `incremental`), read from its entry in `…/build-plan` and absent for a source served live; and `annotatedFields`, each `#(index)` dimension's `index` (`declared`, `policy` with `refresh` and `freshness.window` / `freshness.fallback`), a joined dimension by its join-qualified path, and each measure's `rollups` (`grain`), one per rollup the plan builds.
- `GET …/entities`: an `#(index)` dimension's `indexPolicy`, present whether or not its `indexFingerprint` compiled.
- `into` (`connection`, `table`) on every extract finding that has a declared target: `ExtractFinding` on a plan's refused source, a run's failure and `/status`, and a load's `extractFindings` (`ExtractDeclarationFinding`).
- A stored source refused `extract_reader_stored` (serve verdict `extract`) reports `materialization.origin: extract`, with no `refresh`.

See [docs/api-overview.md](docs/api-overview.md) and [docs/extracts.md](docs/extracts.md#findings).
