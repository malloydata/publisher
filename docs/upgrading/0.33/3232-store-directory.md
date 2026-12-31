---
section: operators
breaking: no
situation: A deployment that wants `publisher.db` on a disk of its own
before: `publisher.db` is always in the server root
after: `store.directory` (`PUBLISHER_STORE_DIRECTORY`) names its directory; unset, it is the server root as before. Startup fails with `PUBLISHER_STORE_DIRECTORY_UNUSABLE` when the directory's parent is missing, and with `PUBLISHER_STORE_NOT_MOVED` when the directory holds no store and the server root holds one or `publisher_data/` holds package folders (both names are proposed)
action: to use it, stop the server, move `publisher.db`, its `.wal` and `.unusable/` into the directory, set the variable and start ([the store's directory](local-state.md#the-stores-directory))
rollback: With `store.directory` set, stop the server and move `publisher.db`, its `.wal` and `.unusable/` back into the server root before starting an older release: it ignores `PUBLISHER_STORE_DIRECTORY`, starts on an empty store in the server root, and removes version folders that store has no row for.
---
