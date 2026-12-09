---
"@malloy-publisher/server": patch
---

Suggested fixes and refusal messages name what the author wrote, two status codes are corrected, and compile_model checks `#(column)` at append scope

**[note] An incremental stored table built before 0.22.0 can miss late rows on its first 0.22.0 refresh.** Before 0.22.0 a stored table recorded the run's start time as its mark. 0.22.0 records a mark at least twelve hours behind the clock, and its next delta starts at the newest stored row at or below that mark. A mark recorded by an earlier release has no such margin, so the first 0.22.0 delta starts at the newest stored row and does not re-read the twelve hours below it. A row stamped in those twelve hours that landed after the last pre-0.22.0 refresh is not copied. It is counted in the source's `persist-incremental-late-rows` warning (`lateRows`). A later refresh whose mark falls below that row reads it. Otherwise a full rebuild (`reseed`) picks it up. Neither a host's ledger entry nor the mark records which release wrote it, so this release cannot tell an old mark from a new one. **What to do:** if a source's first 0.22.0 refresh warns of late rows, rebuild it once.

**[fix] An unknown key's suggestion names `#(materialize)` (pre-existing).** `persist-unknown-key` on `#@ persist`, or inside `#@ persist { … }`, whose nearest spelling is one of Publisher's keys, now suggests writing that key on `#(materialize)`. For example: did you mean `` `#(materialize) name=` ``? It no longer suggests the deprecated `#@ persist name=`. `needs_qualified_name` on BigQuery now suggests `#(materialize) name="dataset.table"`. The `extract-not-query` example names its columns (`select: id, amount`) and says why: `select: *` also copies a column an extract cannot hold, such as a GEOGRAPHY.

**[fix] Refusal and warning wording (pre-existing).**
- A database refusal says `(database)`, not `(database '#@ persist')`, which was wrong for a `#(materialize)` source. Its remedy says to stop materializing the source.
- A rollup's gate and given refusals name `#(rollup)`, not `#@ preaggregate`, and no longer call the rollup's generated name a source.
- `extract_reader_stored` tells the author to query the reader itself, which is answered from the extract. It no longer says "live", because an extract is never read live.
- `extract-type-unmapped` in a build plan's `refusedSources` names a native column by its origin type (`GEOGRAPHY`), as the 409 does, not `sql native`.
- `join-bypass` is listed once per source, under the file that declares it, not once per file that imports it.
- A refused persisted view or query's `*-not-built` warning has `subject` `<source> -> <view>` or the query's name. It no longer uses its generated build source's name (`<source>__<view>__view`, `<query>__query`).
- The as-of-build warning on a `#(materialize)` view or query is `materialize-reads-current-time`, worded for `#(materialize)`, where it was `persist-reads-current-time`.

**[fix] compile_model at `append` scope checks `#(column)` notes (pre-existing).** A package load already failed a `#(column)` key other than `compare=`, or a `compare=` other than `"exact"`, on a `select:` or `group_by:` output as it does on a dimension. compile_model at `append` scope accepted the same note silently. It now reports it as an error.

**[fix] A statement BigQuery rejects answers 400 (pre-existing).** SQL run through a connection that BigQuery rejects as `invalidQuery` now answers 400 with BigQuery's message, as a Postgres syntax error does. That covers a syntax error, a reserved word used as an alias and an unknown name. It answered 502 "Upstream connection error" before. The same rule applies to the connection's schema and table listing routes. Every other BigQuery reason keeps its status.

**[change] A freshness mistake in `publisher.json` answers 400, not 424.** A `materialization.freshness` window or fallback Publisher cannot read now fails a publish with 400, as the same mistake on an annotation does. It answered 424 before. Every other unusable `publisher.json` key still answers 424.
