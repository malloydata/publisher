---
"@malloy-publisher/server": patch
---

A join written in a query checks the gates of every source it reads, exported or not

A caller's join into an exported source is held to the gates of the sources behind it, as `docs/authorize.md` says. When one of those sources was not exported by the queried file (a member of a `compose()`, or the source an exported named query runs on), its gate was not applied to the join. Now its `#(authorize)` lock is decided, and its `#(access_filter)` is applied, or refused where it cannot be, as it already was for an exported source. Running the same source or query directly was already checked. If your package gates an unexported source this way, a query that joins to it may now be refused or return fewer rows.
