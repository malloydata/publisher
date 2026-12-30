---
"@malloy-publisher/server": patch
---

An `#(extract)` over a stored source that is itself built on another stored source is built (#3206)

Its build failed each time, saying that its query does not read the inner source's table, and its readers were answered 409. The outer source's table already holds the rows it took from the inner one, so the extract is now built from that table alone. An inner source that the extract also reads directly, in a join for example, must still be read from its own table.
