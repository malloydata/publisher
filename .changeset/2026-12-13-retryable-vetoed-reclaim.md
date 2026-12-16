---
"@malloy-publisher/server": patch
---

A version's reclaim drops a table a binding kept, once nothing binds it

When a version is archived or deleted, its own auto-run tables are reclaimed once, and their run records are deleted whatever came of the drops. A table a loaded copy of a package was bound to (a host's manifest, an extract generation it serves) was kept and then never dropped. Such a table now keeps its run record, naming only that table and marked superseded, so a version unarchived meanwhile does not bind it: until a build, its stored sources follow their fallback and its extracts answer 409 `SOURCE_REFUSED` (`load-table-unbuilt`). The reclaim is tried again after each later auto-run of the package commits, and at the next start, and drops the table once nothing binds it. Each retry reads the bindings under the package's lock, as a caller's drop does, so a table bound again just before the drop is kept. A publish that reuses a deleted version's id still deletes all of that version's run records first, a kept table's included, so the new version never binds the old version's tables. Other tables are still tried once. See [docs/package-versions.md](https://github.com/malloydata/publisher/blob/main/docs/package-versions.md).
