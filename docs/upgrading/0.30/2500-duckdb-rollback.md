---
section: operators
breaking: no
situation: The DuckDB engine moves from 1.5.5 to 2.0.1
before: DuckDB 1.5.5 in the server, the Docker image's CLI and its baked extensions
after: DuckDB 2.0.1, with extensions under `~/.duckdb/extensions/v2.0.1/`; Publisher's own files keep a format DuckDB 1.5 opens
action: if you bake or mirror DuckDB extensions yourself, fetch them for v2.0.1
rollback: 0.29.x opens `publisher.db` and the DuckDB files Publisher wrote. It cannot attach a DuckLake catalog created on 0.30.0 (format 1.1): create a catalog again on 0.29.x, under another name, and build its tables and extracts again. A DuckLake catalog kept in a DuckDB file is not covered by that format either: restore it from a backup taken before the upgrade.
---
