---
"@malloy-publisher/server": patch
---

A join written in a query checks the gates of unexported sources it reads

`docs/authorize.md` says a caller's join is held to the gates of the source it enters. Some gates were not applied when they were on a source the queried file does not export, such as a member of a `compose()` or the source an exported named query runs on, or on one in a file it imports. Now the `#(authorize)` lock is decided and the `#(access_filter)` is applied. Where the filter cannot be applied, or the server cannot tell which source the join reads, the join is refused. Running the same source or query directly was already checked.

If your package gates a source this way, a query that joins to it may now be refused or return fewer rows. A join is also refused, for every caller, when it reads an unexported source of another file and the queried file has a different source of the same name: import that source under another name to have its gates decided.
