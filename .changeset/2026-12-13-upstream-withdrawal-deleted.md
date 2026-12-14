---
"@malloy-publisher/server": minor
---

`/status` no longer reports a serving package as stale and transient over an unread upstream

**[breaking] `/status` no longer reports a serving package as `stale: true, transient: true` (with `sources` and `lastError`) because an upstream table of its stored tables could not be read.** Since 0.25.0 a stored table keeps serving within its freshness bound whatever its upstream did, so that entry described nothing that changed what a query gets. The `sources` field of a `loadErrors` entry is gone with it. Publisher also stops re-reading those upstream tables in the background. A version's upstream drift is still reported by its binding check, as `inputFindings` on `/status` and as refusals.

**An answer can move from live to stored.** The deleted re-read also recorded the upstream columns it read as this process's last reading. Now, after a failed reload, a re-derivation that does not refresh (after another connection is edited, after a bind finds a table incompatible, or after a missing container appears) plans from the columns recorded before that reload. A stored source whose upstream column changed meanwhile keeps its address, and keeps serving its stored table within its bound. Before, it moved to a new address and answered live, or was refused `load-table-unbuilt` under `freshness.fallback="refuse"`. The next reload that compiles reads the change.

Three messages lose their upstream wording:

- The `/status` stale message for a failed reload of an unversioned package no longer names changed or unread upstream tables. The compile error stands alone.
- The `model-recompile-failed` warning names the file, its sources and the compile error, but no longer the changed or unread upstream tables.
- The log lines a failed publish wrote about changed or unread upstream tables, and the background re-read's line about a changed upstream, are gone.

**Who is affected:** a client or alert that reads a `loadErrors` entry with `transient: true` and `sources`, or matches the upstream sentences in those messages. **What to do:** read upstream drift from `/status` `inputFindings` instead. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md) and [docs/inputs.md](https://github.com/malloydata/publisher/blob/main/docs/inputs.md#4-the-binding-check).
