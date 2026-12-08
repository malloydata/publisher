---
"@malloy-publisher/server": patch
---

A rewritten `storage=` declaration carries its keys onto its extract in the form the extract reads, and keeps its query metadata

**[fix] A `merge_key=` naming one column as a string no longer stays a string on its extract (pre-existing).** On a `#@ persist storage=` or `#(materialize) storage=` source, `merge_key="id"`, `merge_key=id` and a name with space around it are carried onto the generated extract as `merge_key=["id"]`, with a new `storage-rewritten-key` warning naming the declaration as written. A name with space around it, which the source's own route trimmed, no longer fails the load. A `merge_key=` of more than one column, and a `lookback=` that is not one duration, still fail the load: neither has one reading on an extract.

**[fix] A rewritten declaration's `query_metadata` rides its extract's origin reads (pre-existing).** It was dropped, with a "not applied" note in the `storage-rewritten` warning. It is now applied over the package's `queryMetadata`, property by property, under the connection's enforced layer and the run's context. The camelCase `queryMetadata`, which failed the load as `extract-unknown-key`, is read as `query_metadata` with a `storage-rewritten-key` warning; a declaration that writes both fails the load. `#(extract)` takes no `query_metadata`, so the `storage-rewritten` warning now says to set it in `publisher.json`'s `queryMetadata` when you write the `#(extract)` by hand.

**[fix] A finding about a rewritten declaration names what its author wrote (pre-existing).** A key its extract refuses fails the load as `#@ persist storage="<dest>" on <source> (<file>:<line>)` (or `#(materialize) storage=…`), the line its note is on, never `#(extract) on <source>`, which nobody wrote.

**[change] A dropped `freshness.fallback=` is a `storage-rewritten-key` warning.** It was a "not applied" part of the `storage-rewritten` warning; it is now its own warning line, at the declaration's note. The fallback is still dropped. A hand-written `#(extract)` keeps failing the load for every one of these keys. See `docs/extracts.md`.
