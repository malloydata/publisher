---
"@malloy-publisher/server": minor
---

BREAKING: a host's bind whose host-owned mark the store cannot write now fails, and is undone

**[fix] Adopting a version is written row first.** A manifest bind a host asks for (`PUT …/versions/{v}/manifest`, or a placement or re-publish naming `manifestLocation`) makes the version host-owned. When the store could not record that, the bind still answered 200 and the mark lived only in memory, to be written again at the next bind, so the row and the server disagreed about who owned the version until then. The mark is now written to the row first: a write that fails fails the request (503 when the store's error is transient, else 500, saying the store could not record the host's ownership), the bind is undone (the row names the manifest it named before, and the version serves what it served) and nothing is marked in memory. A host's instructed run already failed this way, and now also leaves nothing marked in memory. **Who is affected:** hosts binding while the store cannot be written. **What to do:** retry the request once the store is writable. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#2-api-clients-and-hosts).
