---
"@malloy-publisher/server": patch
---

A build of an `#(extract)` writes nothing once its connection leads to another database

An extract's table is named for the database that its origin connection leads to. When the connection was edited to lead to another database, a build sent before the extract was planned again wrote the other database's rows under the first one's name.

Such a build now fails with the finding `extract-origin-changed` and writes nothing, also when the connection was edited, or edited and set back, while the build read. Build again from a plan made since the edit: a query or a check of the version makes one. An edit that keeps the database, such as a new password, changes nothing.

If a connection was edited this way on an earlier release, build the extract again in full: a standalone run with `reseed`, or a host's next full generation.
