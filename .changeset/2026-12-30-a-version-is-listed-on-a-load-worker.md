---
"@malloy-publisher/server": patch
---

A package version is listed on a load worker, so a publish and a start hold the main thread for less time

When a version is published, or a server starts with versions it has kept, the server lists the version's sources, fields, reports and the tables it reads. That work ran on the main thread, where queries are answered. A package-load worker now does it, as one more job of the pool `packageLoad.workers` sizes, and the listing has the same content as before.

One thing a publish does differently. A report tile whose own query names a connection directly (`duckdb.table(...)` or `.sql(...)` written in the tile) is no longer compiled when the version is published, as it already was not when a server listed a kept version at a start. Two things follow. Every such tile, in a grid report and in a linear one, has no givens recorded, so the viewer sends it the report's whole control row. And a publish that was refused because such a tile, in a linear report, read past the `#(carries)` list of its source is now accepted. Running such a tile is refused as before: a query sent to the server may not name a table directly.

Each load worker takes more memory than before, about 100 MB when idle in a measurement on a Mac, and a listing waits for a worker like any other load. A package-load job that takes 30 seconds or more, its wait included, is logged as `A package-load job was slow`.
