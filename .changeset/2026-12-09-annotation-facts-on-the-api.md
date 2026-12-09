---
"@malloy-publisher/server": patch
---

The API reports what Publisher reads from a model's annotations, so a host need not parse them

**[new] Annotation facts on the API.** New response fields only; nothing is removed or changed.

- `GET …/models/{path}`: each source carries `materialization` (`origin` `persist`, `materialize` or `extract`, and `refresh` `full` or `incremental`), read from the build-plan entry of the file that declares it (an imported source included) and absent exactly when the source is answered live; and `annotatedFields`, each `#(index)` dimension's `indexPolicy` (`refresh`, `freshness.window`, `freshness.fallback`), a joined dimension by its join-qualified path, and each measure's `rollups` (`grain`), one per rollup the plan builds. An extract refused for a finding, and a stored source over an extract's reader, report `origin: extract`: neither is answered live.
- `GET …/entities`: an `#(index)` dimension's `indexPolicy`, present whether or not its `indexFingerprint` compiled.
- `into` (`connection`, `table`) on every extract finding that has a declared target: `ExtractFinding` on a plan's refused source, a run's failure and `/status`, and a load's `extractFindings` (`ExtractDeclarationFinding`).

See [docs/api-overview.md](docs/api-overview.md) and [docs/extracts.md](docs/extracts.md#findings).
