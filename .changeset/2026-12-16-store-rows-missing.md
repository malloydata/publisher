---
"@malloy-publisher/server": patch
---

A boot on a store that lost its write-ahead log says so, and keeps the package files

**[fix] A store reset by a missing or torn `publisher.db.wal` is no longer silent.** A copy or restore that takes `publisher.db` without its `.wal` after a crash, or a torn `.wal`, opens as a store that lost the commits only the log held, and the server booted ready on it with nothing said. The package files under `publisher_data/` outlive the log, so the boot now compares them with the store: when it finds package folders with no rows that cannot be one crashed first publish (an environment folder with no row, more than one versioned package folder, a folder with more than one version, or any versioned one after an open with no `.wal`; a folder in the layout before versions, which deleting a package that failed to load keeps, is not counted), it logs `store_rows_missing` at error level, lists each package in `/status` `loadErrors` with the code `store-rows-missing`, and counts them in `PUBLISHER_READY`'s `load_errors=`. It also keeps those folders: the crash cleanup used to remove a version or package folder no row owned, which took the files of a lost package with it. The boot is not refused, and the strict readiness probe is not failed by it. **Who is affected:** standalone servers whose store was copied, restored or torn. **What to do:** when the entries appear, restore `publisher.db` together with its `.wal` from a backup, or create the environment again and publish each package again; an entry clears once its package is registered. See [docs/local-state.md](docs/local-state.md).

Fixes #2345
