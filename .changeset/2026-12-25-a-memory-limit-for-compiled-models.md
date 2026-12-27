---
"@malloy-publisher/server": patch
"@malloy-publisher/create-malloy-package": patch
---

Compiled models are kept in memory under a limit, and read from disk when they are not there

`packageLoad.modelCacheMaxBytes` (`PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES`, `--package-load-model-cache-max-bytes`, unset: a quarter of the server's memory, at most 1 GiB) limits the memory that compiled models take. Over it, the model used longest ago leaves memory, and the next query that needs it reads it from disk, with no compile. Package versions with the same files share one model. A model that a query is using never leaves, so memory passes the limit while the models in use do not fit. `0` keeps nothing between queries.

New metrics: `publisher_model_cache_bytes` beside `publisher_model_cache_max_bytes`, `publisher_model_cache_entries`, and `publisher_model_cache_reads_total{from}` (`memory` or `disk`).
