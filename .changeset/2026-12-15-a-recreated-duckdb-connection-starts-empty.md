---
"@malloy-publisher/server": patch
---

A DuckDB connection recreated under a deleted one's name starts empty and keeps its data

Deleting a DuckDB connection removed its `<name>.duckdb` file 30 seconds later, on the timer that drains the deleted connection, by name. A connection created again under the same name within those 30 seconds opened the deleted database, data included, and then lost its file when the timer ran. The delete now moves the file, and its WAL, aside to the environment's `.retired/` directory at once, and removes them once the deleted connection has drained. A connection recreated under the same name never joins the deleted connection's open database: its first query waits for the deleted connection to drain, as an edit of a DuckDB connection's setup already does, then opens a new, empty database. Where an open file cannot be renamed (Windows), the deleted file is moved aside once the deleted connection has drained, before the path opens again.
