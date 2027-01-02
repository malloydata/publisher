---
section: authors
breaking: yes
situation: A package with a note on `#(freshness)` or `##(freshness)`, in any case, or with a `freshness` at the root of `publisher.json`
before: the package publishes and loads. Publisher reads neither, and says nothing
after: a publish answers 400 with `freshness-key-unknown` and what to write. A version published on 0.32.x that has one does not load either: from the first start on 0.33.0 it answers 400 with the same message, `loadErrors` in `GET /api/v0/status` lists it, and `/health/readiness?strict=true` answers 503. The package's other versions and the other packages answer as before. When the version is `latest`, a request that names no version is refused too. The one long compile of the first start finds these versions: its row under [Operators](#3-operators) says how to prepare for it. `freshness.*` inside `#(materialize)`, `#(rollup)`, `#(extract)` and `#(index)`, `materialization.freshness` in `publisher.json`, and the warning on a model file's `## freshness.*` are unchanged
action: before you upgrade, remove the note or the key, or write what it was meant to say where Publisher reads it: `freshness.window`, `freshness.max` or `freshness.fallback` on the table's own annotation, or the package's default in `materialization.freshness` ([freshness](../../freshness.md)). Then publish that as a new version, since a published version never changes, and archive the old one.
check: Search the model files of every version you serve for `(freshness)`, in any case, and each `publisher.json` for a `freshness` that is not inside `materialization`. Or run the 0.33 server in check mode over your config, which names each one: `npx @malloy-publisher/server@<0.33 version> --check --config <file>`.
---
