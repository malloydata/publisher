---
"@malloy-publisher/server": minor
---

A `-key` deletion means the same thing on every annotation route, as Malloy reads it

Publisher reads a route's notes the way the compiler merges them, so a later `-key` deletes the key on every route, and every route treats a deletion the same way. Deleting a key the route reads, or one it has retired, declares nothing. Deleting any other key is reported as that key would be: `<route>-unknown-key`. Malloy also keeps a deletion when a later note writes the key again with `key=`, so the key stays deleted. Only `key:=` sets it again. A key written into a group a `-key` deleted (`-freshness`, then `freshness.window="2h"`) is set. Publisher now reads every value by its full path, as the compiler applies it, and never gates a key on its group.

These loads used to fail or misread the notes, and now load as written:

- `#(materialize) -storage` (or `-name`, or any key it reads) failed the load as `materialize-invalid` ("must be a string"). The source now plans without the deleted key.
- A deleted property in a group on `#(materialize)` failed the load: `-freshness.window` as `materialize-invalid`, and `-query_metadata.team` as `query-metadata-invalid`. The group is now read without it.
- `#(materialize) -storage` on a view or a named query failed the load as `materialize-retired-key`. It now declares nothing.
- `#(materialize) -sharing` (or another retired key) failed the load as `materialize-retired-key`. It now declares nothing.
- On a measure, `#(rollup) grain=[…]` followed by `#(rollup) -storage` failed the load as `rollup-invalid` ("needs grain=[…]"). Each `#(rollup)` line is still one grain. A line that only deletes keys now deletes them from the line above it, so the rollup keeps its grain.
- `#@ persist` followed by `#@ -name` warned `deprecated-persist-keys` for the key it deletes. It no longer warns.
- A `storage:=` is read as a `storage=`: on a source it is rewritten to an extract, and on a `#(rollup)` it is dropped with a `storage-rewritten` warning.
- When a source's `storage=` is rewritten to an extract, Publisher reads the route as the compiler merged it. It no longer re-applies each `-key` by hand. A `storage=` on a `#(rollup)` that a later `-storage` deletes is no longer dropped with a `storage-rewritten` warning. The rewrite now finds `storage=` with the tag parser, so it never edits inside a quoted value such as `name="s.storage=a"`.

A new warning, `annotation-deleted-key-reset` (warn only), names both lines when a note writes a plain `key=` (or a bare `key`) after a `-key` on the same route of the same object deleted it, because Malloy keeps that key deleted. To set the key again, write `key:=…`, or remove the `-key`. The warning applies only to the routes Publisher reads, and on the `#` route only to the tags Publisher owns (`# drill`, a given's controls). It never applies to Malloy's render tags (`# bar_chart`, then `# -bar_chart -viz line_chart`), nor to `#(filter)`, whose reader is unchanged. It is not raised for `key:=`, or for a key written into a deleted group, since the compiler sets both.

The message for an unknown or retired key on `#(materialize)` now reads as it does on every route: "`` `nmae=` is not a key `#(materialize)` reads, so it does nothing (did you mean `name=`?) ``". The codes are unchanged.

**Breaking changes**

- A deletion of a key the route does not read now fails the load on the routes whose unknown keys already do: `#(index) -bogus` (`index-unknown-key`) and `#(extract) -bogus` (`extract-unknown-key`). Before, they loaded silently. On the tags Publisher owns on the `#` route it warns, as an unknown key there does: `# drill { -bogus }` (`drill-unknown-key`), and a given's `# -bogus` (`given-control-unknown-key`).
- A `#(materialize)` or `#@ persist` declaration that sets a key, deletes it, and then sets it again with `key=` now reads the key as deleted, as the compiler does. The only place this changes what is built is a `storage=` source rewritten to an extract: `#(materialize) storage="lake" freshness.window="1h"`, then `-freshness.window`, then `freshness.window="2h"` now writes the extract with no `freshness.window`. Before, it wrote `"2h"`. Write `freshness.window:="2h"` to keep it. The load also warns `annotation-deleted-key-reset`.
