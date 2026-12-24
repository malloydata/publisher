---
section: operators
breaking: no
situation: The DuckDB engine moves from 1.5.5 to 2.0.1
before: DuckDB 1.5.5 in the server, the Docker image's CLI and its baked extensions
after: DuckDB 2.0.1, with extensions under `~/.duckdb/extensions/v2.0.1/`; Publisher's own files, and the DuckLake catalogs it creates, keep a format DuckDB 1.5 opens
action: if you bake or mirror DuckDB extensions yourself, fetch them for v2.0.1
rollback: 0.29.x opens `publisher.db` and the DuckDB files Publisher wrote. It also reads and writes the DuckLake catalogs 0.30.0 created, which are format 1.0. It cannot attach one of format 1.1, which 0.30.0 creates only with `PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT=1.1`, and an `ATTACH` in SQL of your own creates unless it passes `DUCKLAKE_VERSION '1.0'`: create such a catalog again on 0.29.x, under another name, and build its tables and extracts again. A DuckLake catalog kept in a DuckDB file is not covered by that format either: restore it from a backup taken before the upgrade.
---
