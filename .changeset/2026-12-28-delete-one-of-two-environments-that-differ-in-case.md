---
"@malloy-publisher/server": patch
---

One of two environments whose names differ only in letter case can be deleted on macOS and Windows

A store written before 0.29.0 may hold two environments such as `Sales` and `sales`. Where the file system ignores case, the two share one folder, and `DELETE /api/v0/environments/{name}` of either was refused with 409 `ENVIRONMENT_FOLDER_SHARED`. The delete now goes ahead: it removes that environment and leaves the shared folder with every file in it, and the other is served as before. A later start removes the version folders that only the deleted one had.

A start with such a pair could also fail with `store_rows_missing`, or remove one environment's version folders as if nothing owned them, when the two held different packages. It now reads the shared folder as both environments' own.

The warning at the start (`store_environment_name_case_variant`) says to delete one of the two by its exact name. A later release refuses to start with both. With `frozenConfig` the delete is still refused with 403: turn it off for one start. See [local-state.md](https://github.com/malloydata/publisher/blob/main/docs/local-state.md#two-environments-whose-names-differ-only-in-letter-case).
