---
"@malloy-publisher/server": minor
---

A DuckLake catalog that Publisher creates has format 1.1

`ducklake.newCatalogFormat` is `1.1` by default; it was `1.0`. It applies to a catalog that Publisher creates, at a storage destination's or a read-write `ducklake` connection's first attach and at the admin API's `POST /catalogs`. A catalog that exists keeps its format. 0.30.x and 0.31.x read and write both formats.

**What to do.** Set `ducklake.newCatalogFormat=1.0` (`PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT=1.0`) if a 0.29.x server or another DuckDB 1.5 tool must attach the catalogs you create. A catalog already created in 1.1 is not changed back by the setting.
