---
section: operators
breaking: yes
situation: A rollback of the store
before: 0.31.x opens a store that a later 0.31.x wrote, and 0.30.x opens a store of 0.31.x
after: six unused tables and five unused columns leave the store at the first start, each secret is stored once, and only 0.31.3 and later open the store again. 0.31.0 to 0.31.2 refuse it with `PUBLISHER_STORE_SCHEMA_MISMATCH`, and 0.30.x and older with `PUBLISHER_STORE_TOO_NEW`
action: upgrade to 0.31.3 first, on every server, keep the same `store.secretsKey`, and [back up the store](../../local-state.md#what-a-backup-must-include) before you start 0.32.0. On Postgres, first drop any view of your own over `packages`, `versions`, `version_contracts`, `entity_embeddings`, `entity_keyphrases`, `incremental_ledger`, `catalog_nodes`, `catalog_edges` or `dimension_values`: one that reads what is dropped stops the upgrade at migration 0042, 0043 or 0045, and 0.31.3 still opens the store
check: Confirm that `GET /api/v0/status` answers `version` 0.31.3 or later before you upgrade.
rollback: To run a release older than 0.31.3, restore the backup you took before the upgrade. With the store in `publisher.db` and `store.onUnusable: recreate`, 0.30.x and 0.29.x do not refuse the store: they set it aside and start with an empty one, and a second such rollback deletes the one set aside first: copy `.unusable/<time>/` elsewhere before starting 0.32.0 again. A store on Postgres is refused under that setting too.
---
