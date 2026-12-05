---
"@malloy-publisher/server": patch
---

An extract build fails when a value cannot be cast to its column's declared type

**[fix] An extract's build now fails, and writes no generation, when a value cannot be cast to its column's declared type** (a boolean the origin returns as `'Y'`, an integer past 38 digits). Before, it retried without that class of casts and stored the types the warehouse computed, leaving the later findings check to catch a lost value. The failure is not retryable (v0 `retryable: false`), its `reason` never quotes the value, and the previous generation keeps serving. `publisher_storage_column_type_mismatch_total{stage="build",declared="cast_failed"}` still counts it.

**Who is affected:** extracts whose origin returns a value its declared column type cannot hold. **What to do:** fix the column's type in the extract query (cast it in Malloy), then build again. See "Build failures" in docs/extracts.md.
