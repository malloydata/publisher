---
"@malloy-publisher/server": patch
---

Publisher.db changes shape only through recorded migrations

**[new] `publisher.db` keeps a migration ledger, `schema_migrations`, and each boot applies the migrations it has not recorded.** The schema's whole history up to 0.18.10 is migrations 0001 to 0019, one per change, so the first boot of an existing store records all 19 without changing its data: the column additions, re-keys and drops each earlier boot ran, run once more and recorded. Each migration runs in its own transaction with its ledger row, so a crash inside one leaves the store at the migration before it, and the next boot finishes. How to write one is in [docs/migrations.md](docs/migrations.md).

**[change] A store whose schema no migration explains now stops startup, with `PUBLISHER_STORE_SCHEMA_MISMATCH`.** Before, the boot logged that `publisher.db` "does not match the schema this build declares" and carried on, and the writes naming the missing or different column failed later. Now `PUBLISHER_INIT_FAILED` names each difference (a table or column missing, or a column whose type, nullability, default or constraints changed) and readiness never turns `200`. What a store holds beyond the declaration, such as a table an older release left behind, is still left alone.

**[new] A store that applied a migration since changed is refused, with `PUBLISHER_STORE_MIGRATION_CHANGED`, before anything is changed.** The ledger records the SHA-256 of each migration's file, and every boot compares each recorded migration with this release's copy.

**[new] A store migrated by a newer release that this one cannot read is refused, with `PUBLISHER_STORE_TOO_NEW`, before anything is changed.** Each migration records whether the release before it can still read the store. Every migration so far says it can, so rolling back to the previous release keeps working; the first that says it cannot will be called out in these notes.

**[change] `--initialize-storage` drops every table `publisher.db` holds except the search index's, read from the store rather than from a list,** so a table no release declares any more (such as `build_manifests` from 0.0.205 and earlier) goes too, and then runs every migration again.

**Who is affected:** everyone, on the first boot after the upgrade; nothing to do. A store edited by hand, or one an unreleased build changed, may now be refused with `PUBLISHER_STORE_SCHEMA_MISMATCH`: restore a backup of `publisher.db`, or start once with `--initialize-storage`.

Covers #2216
