---
"@malloy-publisher/server": patch
---

A stale build-ledger entry is dropped, not a 400

A `buildInstructions.ledger` entry naming a table the run does not instruct, a source that is not incremental, or a source whose `sourceEntityId` moved no longer refuses the whole create with `400 BUILD_INSTRUCTIONS_INVALID`. It is dropped with a logged warning, as a malformed entry already was, and a source whose definition moved seeds under `lineage_changed`. Two entries for one table are still a 400. See [docs/materialization.md](docs/materialization.md).
