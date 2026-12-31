---
"@malloy-publisher/server": patch
---

publisher.db: three tables nothing reads any more are emptied

Migration `0033_empty_retired_tables` empties `entity_embeddings` and `entity_keyphrases` (unused
since 0.12.0) and `incremental_ledger` (unused since 0.27.0), and a package or environment delete
no longer deletes from them. Every 0.28.x opens the store afterwards; a server rolled back to 0.26.x
finds `incremental_ledger` empty and seeds each incremental source in full once. 0.30.0 drops the
tables; 0.28.3 is the oldest release it rolls back to. See [docs/migrations.md](docs/migrations.md#dropping-a-table) and #2844.
