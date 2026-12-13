---
"@malloy-publisher/server": patch
---

An extract's staged origin read no longer hangs while writing its rows

**[fix] A staged read from an origin DuckDB no longer waits forever partway through a large read (pre-existing).** The rows were written through a Node write stream that waited for its `drain` event when its buffer filled, and under Bun on Linux that event can fail to arrive, so the read stopped with its origin connection still held and every later statement on that connection queued behind it. Rows are now written in batches, each write awaited, so nothing waits on an event. The staged file and the rows it holds are unchanged.

**[fix] An S3 package download no longer risks the same hang (pre-existing).** Each object's body was piped into a Node write stream, which waits on the same `drain`. Each chunk is now written to the file and awaited before the next is read, so memory stays at one chunk. An error mid-transfer cancels the body and closes the file.
