---
"@malloy-publisher/server": patch
---

The deadline of a bulk embedding request can be raised, so a local CPU embedding server can build an index

**[fix] `retrieval.embedding.timeoutMs` sets the deadline of each bulk embedding request in the package and connection-schema indexes (#1574).** It was a fixed 30 s, so a slow embedding server, such as Ollama serving `bge-m3` on a few CPU cores, timed out on every attempt and a package's embeddings never built. Set it in the `retrieval.embedding` block, or with `PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS` or `--retrieval-embedding-timeout-ms`. The default stays `30000`, so nothing changes for anyone who leaves it unset. The connection-schema index now sends its tables in requests of at most 256, as the package index does, and its timeout warning and the package index's error both name the setting. A search query's embedding keeps its 5 s limit. Thanks to @shugav.
