---
"@malloy-publisher/server": patch
---

An extract whose origin is down keeps serving its bound generation after a restart

**[fix] An extract whose origin cannot be reached keeps serving the generation bound at its address on any load, a server's first after a restart included.** The address is computed from the extract's text and its connections' dataset identities, with no call to the origin, and the bound generation is found there, in a host's manifest or the server's own run store. It is served with an `extract-origin-unreachable` warning, and its builds fail until the origin answers. A generated extract's hold also needs its decision digest to match, as before. Before, a hand-written extract was held only by a server that had already computed its address while the origin answered, so a restart refused it.

One limit, unchanged in kind: when the origin's connection cannot be looked up at all, its dataset identity is unknown and no address can be computed. That extract is refused alone (409 `EXTRACT_REFUSED`) whatever is bound, until the connection resolves; a long-running server that had held it at a remembered address now refuses it too, so a restart and a running server agree. See docs/extracts.md, "The outcome rule".
