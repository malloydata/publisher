---
"@malloy-publisher/server": minor
---

Incremental marks name their rule, a repeated merge key is on the manifest, and a source read through an extract says so

**[change] Every incremental boundary now says which rule placed it.** A stored table's manifest entry carries `ledger.markRule` (v1 `incremental.markRule`), and an incremental extract generation carries `extract.markRule`: `zoneless_clock_minus_12h` for a date or zone-less timestamp watermark (its newest value at or below twelve hours behind the run's UTC clock), `zoned_clock` for a `timestamptz` one (at or below the clock), and `newest_value` for a number or string. A boundary an earlier release recorded reads `unknown` on a stored table; an extract generation an earlier release built carries no `markRule`. A mark recorded before 0.22.0 has no twelve-hour margin, so rebuild once if the first refresh from it reports `lateRows`.

**What client authors do:** accept the new field on `LedgerEntry`, `IncrementalBoundary` and `ExtractManifestFields`. A host that stores ledger entries field by field stores `markRule` and returns it in `BuildInstructions.ledger`; one that drops it loses nothing but the rule, which then reads `unknown` on a run that applies nothing. A generated client with closed enums needs the new values. **After a downgrade and a re-upgrade**, a stored table's `markRule` may be stale on a ledger row the older release advanced while rolled back: that release keeps the column but does not write it. It is right again from the next mark this release records.

**[change] A repeated `merge_key=` is on the run's manifest entry.** When an incremental refresh finds one key on more than one row of the source (its delta rolled back and the table rebuilt, or a rebuilt table holding a key twice), the source's manifest entry carries `mergeKeyNotUnique: { mergeKeys: [...] }`, in v0 and v1. It is the finding the `persist-incremental-merge-key-not-unique` warning names, which was only in one replica's memory and its log.

**What client authors do:** read `mergeKeyNotUnique` from the run's manifest instead of the warning or the log. A client that validates `ManifestEntry` strictly needs the field.

**[change] A stored source refused over an extract's reader reports `extract`, not `live`.** A stored source (`#(materialize)`, `#(rollup)`, `#@ persist`) refused because it reads an extract's reader (`extract_reader_stored`) has no table of its own, and its queries are answered from the extract's copy, never live. Its serve verdict (`ServeVerdict.verdict`) is now `extract`, with no `reason` and no `fixes`, where it was `live` with reason `refused` and a message saying it was answered live. Its materialization summary row and `/status` digest entry say `serves: extract`, where they said `not_judged`, and a dry run's `servePath` is `extract`.

**What client authors do:** add `extract` to the `serves` values you handle (`MaterializationItem`, the digest's `notServed`) and to `ServeVerdict.verdict`, and read it as answered from an extract, neither from a table of the source's own nor live. A client that treats an unknown verdict as `live`, as the spec says, keeps working but reports these sources as live.
