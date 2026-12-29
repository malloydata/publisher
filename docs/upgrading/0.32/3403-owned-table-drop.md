---
section: operators
breaking: yes
situation: An admin API `DELETE /catalogs/{catalog}/schemas/{schema}/tables/{table}` of a table that a materialization build marked as its own, in any schema and on an admin-only server too
before: the table is dropped, even while a package serves it
after: `409 TABLE_OWNED_ELSEWHERE`, whose message names the mark and the package's own drop route; nothing is dropped. The same answer when a write of the table commits during the drop
action: Use the drop route that the message names, or, when the package is gone, repeat the call with `ownedBy` set to the mark, whole and URL-encoded
check: Find scripts and jobs that call the admin API's table `DELETE` on stored tables or extracts.
---
