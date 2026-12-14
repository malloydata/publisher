---
"@malloy-publisher/server": patch
---

A manifest fetch an object store failed is retried, and a version keeps its last bound manifest

A manifest bind whose fetch timed out, met an object store's 408, 429 or 5xx, or a network failure is now retried in the background with backoff, as a transient database error already was; before, the version stayed `bind_failed`, serving live, until the host bound it again. A host-owned version whose load cannot fetch its manifest binds the manifest it last bound on this worker at that location, if any, and reports its digest. A fetch past its 15 s deadline now aborts its download, and a build's seed from the bound manifest gets the same deadline. See [docs/upgrading-to-0.26.md](docs/upgrading-to-0.26.md).
