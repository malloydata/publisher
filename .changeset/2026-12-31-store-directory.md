---
"@malloy-publisher/server": patch
---

`store.directory` names the directory that holds `publisher.db`

`publisher.db`, its log and the store set aside (`.unusable/`) are in the server root unless `store.directory` (`PUBLISHER_STORE_DIRECTORY`, `--store-directory`) names another directory, for a deployment that keeps the store on a disk of its own. Everything under `publisher_data/` stays in the server root. Unset, the store is where it was; the one change for every deployment is the place of a set-aside, below.

Publisher creates only the last folder of the path, so a disk that is not mounted fails startup (`PUBLISHER_STORE_DIRECTORY_UNUSABLE`) instead of starting on an empty store. It moves no store by itself: with the setting set and no `publisher.db` in the directory, startup fails while the server root holds a `publisher.db` or `publisher_data/` holds a package folder (`PUBLISHER_STORE_NOT_MOVED`), and the message says what to move. Both code names are proposed and can change before 0.33.0. Inside `publisher_data/` the one place allowed is `publisher_data/.store`, which `--initialize-storage` and a set-aside leave alone. `--check` ignores the setting.

A store set aside under `store.onUnusable: recreate` now stays on its own disk: `publisher.db` and its log go to `.unusable/<time>/` in the store's directory, and the entries of `publisher_data/` go to `publisher_data/.unusable/<time>/`, where they used to go to `<root>/.unusable/<time>/publisher_data/`. A move is a rename and nothing is copied from one disk to another (an entry whose rename the disk refuses is still copied in place), and `--initialize-storage` leaves them alone, as before.

A release without the setting ignores `PUBLISHER_STORE_DIRECTORY` and starts on a store in the server root: before a rollback, move `publisher.db`, its `.wal` and `.unusable/` back there. `docs/local-state.md` has the detail.
