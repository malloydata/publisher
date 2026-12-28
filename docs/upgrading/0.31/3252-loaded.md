---
section: clients
breaking: yes
situation: `loaded` on a version's entry in `GET /status` and on `GET …/packages/{pkg}/status`, and `status.serving`
before: whether the version is in memory. `notLoadedReason` says `not_requested` or `memory_unloaded` for one that loads on its next request
after: whether this server takes queries for the version, wherever its compiled models are. The two reasons are no longer sent; a version with `loaded: false` reads `load_failed`, `bind_failed` or `archived`, until a restart, a reload or an edit that removes the reason (an archived one, until it is unarchived). `load_failed` now also stands for a load that ran out of time and for a full disk; after either, nothing tries again by itself. It also stands for a version whose `index.malloy`, or a file that `explores` names, reads a table that cannot be read and that has no whole contract yet; a request for it answers 503 `CONTRACT_UNAVAILABLE` (`detail.reason` `table_unreadable`), it is tried again, also when a query names it, and then reads `loaded: true` by itself. `notLoadedMessage` says which. The new `saved` says whether its compiled models are all on disk
action: read nothing about memory from `loaded`, and place no version again because of memory; look at `notLoadedReason` for each version that is not archived and not loaded
check: Find code that handles `not_requested` or `memory_unloaded`.
---
