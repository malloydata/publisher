---
"@malloy-publisher/server": minor
---

`freshness.fallback="refuse"` holds also for a query through a file that does not import the source that declares it: the query gets the source's table, or 409 `SOURCE_REFUSED`, where it could run live. The package's `warnings` tell of each file with such sources (`freshness-refuse-through-files`). A file in which nothing leads to the table answers 409 even with a good one, and must import the stored source too: one that imports only a named query on it, or a source that reaches it through a join written in place or through a query in another file. Under any fallback, a file that imports by name an extension of a stored source (`import { y } from "c.malloy"`) is now answered from that source's table, where it could run live. To keep the live answer of a `refuse` source, remove `refuse` from the source.
