---
"@malloy-publisher/server": minor
---

A published version is loaded at the start, and answers by its input contract

**[breaking] Look at each file's answer, and at the reasons that are no longer sent.** What a client or an operator has to change:

- **Reasons that are no longer sent.** Remove code that waits for 409 `COMPILE_SUPERSEDED`, the warning `model-recompile-failed` or the detail `capture_set_aside`. A bind compiles no model, so a table that was dropped shows as a refused input: 409 `SOURCE_REFUSED`.
- **A package can load and have a file that is refused.** When a table cannot be read, its database does not answer, or a connection's secret cannot be decrypted, only the files that read it are refused. Before, the whole package failed. `loadErrors` in `GET /status` says so for a package with no version and for a secret.
- **A manifest bound with no `contractLocation` keeps the contract that the server captured.** A query over a table that lost a column is then refused. Publish a new version when a table's columns change.
- **A recorded contract that cannot be used stops its version**, also one whose location `contractLocationRoots` no longer admits: 424 or 503, where it was answered unchecked. Admit the location again, send the right file as `contractLocation`, or publish a new version.
- **`freshness.fallback="refuse"` holds in more cases.** Such a source answers 503 while its manifest cannot be read or its connection was just edited, and 409 while the schema that its `name=` gives does not exist in a package with no version.
- **In watch mode,** a `PATCH` of `explores`, `queryableSources`, `scope`, `materialization` or `manifestLocation` loads the package again, and is refused with the compile errors when a file on disk does not compile. A load can fail once with 424 when a file with an extract is saved during it.

The upgrade guide has a row for each, with what to do.
