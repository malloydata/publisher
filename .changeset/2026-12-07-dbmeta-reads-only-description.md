---
"@malloy-publisher/server": minor
---

`#(dbmeta)` reads only `description=`, and fails the load on any other key

**[breaking] A `#(dbmeta)` note with a key other than `description=` now fails the publish and the load as `dbmeta-unknown-key`.** That includes a path under it, such as `description.lang="en"`, and a key in another case, such as `Description=`. The message names the file, the line, the note and the key, and suggests `description=` when the key is a close misspelling (`descripton=`). Before, such a key loaded and did nothing: a misspelled `description=` silently left the table or column without the database's description in `get_context`. The note a BigQuery connection with `dbmeta` on writes is unaffected, since it carries only `description=`.

**Who is affected:** a package with a hand-written `#(dbmeta)` note that sets any other key. **What to do:** rename a misspelled key to `description=`, or remove the key. See [docs/annotation-reference.md](https://github.com/malloydata/publisher/blob/main/docs/annotation-reference.md#dbmeta) and [docs/connections.md](https://github.com/malloydata/publisher/blob/main/docs/connections.md#bigquery-table-and-column-descriptions-dbmeta).
