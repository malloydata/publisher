---
section: operators
breaking: yes
situation: A rollback of the store
before: 0.31.x opens a store that a later 0.31.x wrote, and 0.30.x opens a store of 0.31.x
after: six unused tables and five unused columns leave the store at the first start, and only 0.31.3 and later open it again. An older release refuses it with `PUBLISHER_STORE_SCHEMA_MISMATCH`
action: upgrade to 0.31.3 first, on every server, and back up the store before you start 0.32.0. On Postgres, first drop any view of your own over `versions`: it stops the upgrade at migration 0045, and 0.31.3 still opens the store
check: Confirm that `GET /api/v0/status` answers `version` 0.31.3 or later before you upgrade.
rollback: go back to 0.31.3 or later. An older 0.31.x, 0.30.x and earlier refuse the store; restore the backup you took before the upgrade to run one.
---
