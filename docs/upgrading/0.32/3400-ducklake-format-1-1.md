---
section: operators
breaking: yes
situation: A DuckLake catalog that Publisher creates, with `ducklake.newCatalogFormat` not set
before: it has format 1.0
after: it has format 1.1, which a 0.29.x server and other tools on DuckDB 1.5 cannot attach; a catalog that exists keeps its format
action: Set `ducklake.newCatalogFormat=1.0` if a 0.29.x server or another DuckDB 1.5 tool must attach the catalogs you create
check: Find 0.29.x servers and other DuckDB 1.5 tools that attach your DuckLake catalogs.
rollback: 0.30.x and 0.31.x read and write a catalog of format 1.1. 0.29.x cannot attach one that 0.32.0 created.
---
