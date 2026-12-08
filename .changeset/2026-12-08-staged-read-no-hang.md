---
"@malloy-publisher/server": patch
---

An extract's staged origin read no longer hangs while writing its rows

**[fix] A staged read from an origin DuckDB no longer waits forever partway through a large read (pre-existing).** The rows were written through a Node write stream that waited for its `drain` event when its buffer filled, and under Bun on Linux that event can fail to arrive, so the read stopped with its origin connection still held and every later statement on that connection queued behind it. Rows are now written in batches, each write awaited, so nothing waits on an event. The staged file and the rows it holds are unchanged.
