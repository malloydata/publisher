---
"@malloy-publisher/server": patch
---

A reload whose connection cannot be opened keeps the last good model

This is about a package that is served with no version, as in watch mode. In 0.31.x and later, a reload or a save that found one of its connections could not be opened, for example a `publisher` connection whose token was refused, answered as if all was well: the files that read the connection stopped answering, and `/status` reported nothing. Now the load is refused, as it already was when a table or an SQL text could not be read: a reload answers 424 and names the connection and the reason (503 when the connection's host cannot be reached), the package answers from the last model that loaded, and `/status` lists it with `stale: true`.

While the connection is refused, an edit elsewhere in the same package is not served either, and `/status` says so. Correct the connection, then save or reload the package.

A package whose connection could not be opened when it first loaded is as before: its other files answer, and edits of them are served.
