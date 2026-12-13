---
"@malloy-publisher/server": patch
---

On Windows, a `publisher.db` another process holds is no longer set aside

With `store.onUnusable=recreate`, a boot never sets aside a store another process has open, and two boots never set aside one root's store at once. On Windows neither check fired: DuckDB reports a file another process holds as "being used by another process" there, not as the lock it reports elsewhere, so the boot went on to move the store. Both now refuse on Windows as they do on Linux and macOS, logging `store_recreate_refused`. See [docs/configuration.md](https://github.com/malloydata/publisher/blob/main/docs/configuration.md).
