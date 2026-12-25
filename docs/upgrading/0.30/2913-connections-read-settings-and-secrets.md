---
section: operators
breaking: yes
situation: Stores holding connections or storage destinations, above all ones written before 0.26.2
before: a stored connection is read from the `config` column of its row
after: it is read from the row's `settings` and from the `secrets` table. At the first open, a row stored before 0.26.2 has both written from its `config`, and the server logs how many rows it split. A row whose secret is missing is refused when read, and its environment does not load
action: none for a healthy store. If `loadErrors` in `GET /api/v0/status` names a connections or storage_destinations row, send that environment again with the connection's secret. If this server was ever rolled back from 0.26.2 or later to 0.26.1 or earlier, and a connection or storage destination was edited there, send that entry's full settings and secrets again after upgrading: the older release changed only `config`
rollback: 0.29.x reads `config`, which 0.30.0 still writes whole, so it reads every connection and storage destination 0.30.0 stored.
---
