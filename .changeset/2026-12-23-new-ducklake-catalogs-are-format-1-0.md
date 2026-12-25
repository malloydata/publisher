---
"@malloy-publisher/server": patch
---

`PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT` sets the format of a DuckLake catalog Publisher creates, `1.0` by default

DuckDB 2.0 creates DuckLake catalogs of format 1.1, which a server on 0.29.x or older cannot attach. Publisher creates them in format 1.0, so a rollback keeps them. Set `1.1` (`ducklake.newCatalogFormat`, `--ducklake-new-catalog-format`) once you will not roll back. An existing catalog keeps its format, and an `ATTACH` in SQL of your own is not affected.
