---
"@malloy-publisher/server": patch
---

An extract's address is read from its connection's configuration, so an outage holds what is bound

**[fix] An extract's address no longer depends on opening its origin's connection.** Its dataset identity is read from the environment's configuration of the connection. So an outage keeps the address, and the generation bound there keeps serving with an `extract-origin-unreachable` warning, on a running server and after a restart alike, standalone and hosted. An outage here means a lookup of the connection that fails, a DuckDB connection whose `ATTACH` of a remote database fails, or an origin that refuses every read. With nothing bound, that extract alone is refused (409 `EXTRACT_REFUSED`) and the load succeeds. A generated extract's hold still needs its decision digest to match.

Before, a connection whose lookup failed was refused whatever was bound. A lookup error that named credentials or configuration was read as an incompatible origin and could fail the load; a read that the origin refuses for its login is still incompatible.

Only two cases give no address. A connection missing from the environment's configuration is refused alone, whatever is bound. A configuration that does not say which dataset it reaches (`extract-connection-identity-incomplete`) fails the load. See docs/extracts.md, "The outcome rule".
