---
"@malloy-publisher/server": patch
---

A build goes on over the last good table of a source whose input broke, and checks its own inputs again before it replaces a table

A run of a published version checks the version's inputs before it builds. Until now, a broken input stopped every build that reached it, also through another source's stored table. Now a build that reads another source's stored table is judged by its own inputs only, and is built over that source's last good table, as old as that table. When the same run was to build the other source too, both fail and both keep their tables. Each build checks its inputs again once its `SELECT` has ended, so a change made while it ran keeps the old table. An incremental refresh that writes in place gets only the check at the start of the run. A failure because an input's check has not finished carries `code: source_refused` with `retryable: true`. See [docs/inputs.md](https://github.com/malloydata/publisher/blob/main/docs/inputs.md#4-the-binding-check).
