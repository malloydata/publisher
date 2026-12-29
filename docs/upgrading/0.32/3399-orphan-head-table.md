---
section: clients
breaking: no
situation: An extract's `<address>__head` table is left in the destination after its last generation is gone
before: `drop-storage-materialized-table` answers 404 `TABLE_NOT_FOUND` for it
after: the route drops it once no generation table of the address is left in the destination, and answers 409 `TABLE_IN_USE` while one is. The next build of the address makes it again
action: none. A host that cleans up a destination can drop the head table after the last generation ([garbage collection](../../extracts.md#manifest-entries))
---
