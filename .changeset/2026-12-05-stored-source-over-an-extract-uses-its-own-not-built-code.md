---
"@malloy-publisher/server": minor
---

BREAKING: a stored source over an extract is refused under its own mechanism's not-built warning code

**[breaking] The warning code `extract-reader-stored` is retired.** A stored source that builds on, derives from or joins a definition reading an extract's target is still refused alone, never failing the load, with `RefusedSource.reason` `extract_reader_stored` (v1 `EXTRACT_READER_STORED`) and the same message. Its warning code and route are now the stored source's own mechanism's, as any other refusal of it:

- `#(materialize)`: `materialize-not-built`, route `materialize`;
- `#(rollup)` or `#@ preaggregate`: `rollup-not-built`, route `rollup`;
- a persisted view or query: `persist-view-not-built` or `persist-query-not-built`, route `@`;
- a `#@ persist` source: `persist-not-built`, route `@`.

The load warning line reads `<file>:<line>: [<code>] <message>`, and `publisher_annotation_findings_total{code}` counts it under that code; `extract-reader-stored` is no longer a label value.

**Who is affected:** a client, dashboard or alert that matches the warning code `extract-reader-stored`. **What to do:** match `RefusedSource.reason` `extract_reader_stored` to find these refusals, or the mechanism's `*-not-built` code. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md).
