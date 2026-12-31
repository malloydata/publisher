---
"@malloy-publisher/server": patch
---

A refused manifest bind leaves the version as it was

A `PUT …/manifest` for a version not loaded, refused because the version was archived or deleted while the bind loaded it, or because the load ran out of time, no longer leaves the version host-owned. Before, such a version stayed host-owned for good: this server ran nothing for it on its own, and a clear of its manifest served live rather than its stored tables. A re-publish naming a manifest, refused because the store could not record the host's ownership, also keeps a loaded version on the stored tables it served, rather than serving live until its next rebind.
