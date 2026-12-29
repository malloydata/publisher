---
"@malloy-publisher/server": patch
---

A server that lost its Postgres store no longer ends the session of the server that took it over (#3222)

With `store.postgresUrl` behind a pooler that hands one database session to one client after another, a server that had lost the store's lock could take the new owner's session for its own old one and end it. The new owner then lost the lock, and either server could end up with the store. A server now ends only a session it can prove is its own.
