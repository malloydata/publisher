---
"@malloy-publisher/server": patch
---

Locks and lifecycle: concurrent writes no longer undo or race each other

- **Environment create, update and delete take the environment's lock**, keyed by its name without regard to case, as its load and reload already did. An update that overlapped a delete no longer brings the deleted environment (and its row) back; concurrent creates of `Sales` and `sales` refuse the second as a create after the first always has.
- **Package, version and version-folder locks fold the package name**, so on macOS and Windows, where `Sales` and `sales` are one folder, an install of one and a delete of the other no longer run side by side.
- **Moving `latest` (`PUT …/packages/{packageName}/latest`) and the deprecated PATCH of a versioned package hold the package lock**, so such a move no longer lands while the PATCH resolves and binds `latest`. A publish that promotes its version to `latest` is not ordered against the PATCH. A move re-indexes the copy that serves when it lands, not one it loaded before taking the lock.
- **A connection update reads its stored row under the connection lock**, so two concurrent updates both keep their changes.
- **A package delete takes every version's lock before it removes anything**, so a re-check, contract capture or manifest bind of a version finishes first.
- **A reload or reinstall of an unversioned package keeps the copy a running build uses** until the build settles, instead of releasing its connections under it.
- **A reload reads the location it reinstalls from again under the package lock**: a package installed from another location meanwhile keeps that install.
- **Deleted DuckDB connection files:** an unfinished move of a deleted connection's database (an open file on Windows) is recorded in `.retired/` and finished at the next startup, before any connection opens; after three failed moves an open of the path is refused with the existing `CONNECTION_UNRECOVERABLE` reason, saying to remove the file or restart, instead of a retryable 503 forever; and a delete never retires or moves a file another connection holds open, nor holds up that connection's opens.
- **Housekeeping:** a route re-check that joins a timed one gone stale runs its own instead of answering 500; stopping watch mode waits for a watch setup in flight; the two reclaims spawned after initialization are counted as background work.
