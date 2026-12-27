---
"@malloy-publisher/server": minor
---

A query that reads one build key two stored sources hold in conflict is refused

**[breaking] Two stored sources that compile to the same SQL, bound to different tables, or one bound and one refused, no longer lend each other a table.** A routed query whose compile reads their shared build key, other than through its own answer's table, is refused with 409 `SOURCE_REFUSED`, with the new finding code `load-table-key-conflict` ("two manifest entries claim this table's compiler key; the host must send one"), before any statement runs. Before, it read the table of the first source in plan order. A query answered from a source's own table, or one that never reads the shared key, is answered as before, and a source bound beside a live twin is filed as before.

**Who is affected:** a package with two stored sources of one build placed apart by `name=`, or one of them refused, queried through the other. **What to do:** give the two sources one `name=` so they share one table, or query the source whose table answers. See [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).
