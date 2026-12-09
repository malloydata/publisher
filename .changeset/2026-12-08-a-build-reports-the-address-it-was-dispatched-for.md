---
"@malloy-publisher/server": patch
---

A build reports a source under the address it was dispatched for, or refuses it, never under a new one

A host's instruction names a source by `sourceID` and the content address the build plan gave it. When what the source reads changed at its origin between the plan and the run (an upstream table gained a column), the run compiled the source to a new address, built the table the instruction named, and reported its manifest entry under the new address, which the host could only read as a superseded entry. Such a source is now not built, and fails with the new SourceFailure code `definition_changed` under the address it was dispatched for (`retryable: false`), saying its definition changed underneath it; the host reads the plan again and builds the address it names. See [docs/materialization.md](docs/materialization.md).
