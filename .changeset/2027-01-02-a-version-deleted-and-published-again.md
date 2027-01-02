---
"@malloy-publisher/server": patch
---

A version that is deleted and published again at once can read its own data files

If you deleted a version of a package and published the same version again shortly after, the publish could fail with 424 `INPUTS_REFUSED`. It said that the package's own files, such as `data/orders.parquet`, were gone or could not be read, with DuckDB's `Permission Error: Cannot access file`. The files were there. It happened when work left over from the deleted version opened that version's DuckDB only after its folder was removed: the version published next shared that DuckDB, which allowed no relative path.

What a package's DuckDB may read is now settled once, so the new version reads its files. You do not have to do anything.

A top-level file or folder that is added to a package after its DuckDB connection is made, and before the first statement on it, is refused by its relative path until the next reload of the package.

The first start on this release makes the file of each published version again, so it takes longer than the next ones. The saved models of its files and its stored tables stay as they are. A version that declares an `#(extract)` needs the managed database it extracts into for this: while that database is away, the version is not loaded, where a usual restart serves it. It is tried again when the package is queried or reloaded. Have those databases reachable at that start.
