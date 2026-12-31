---
"@malloy-publisher/server": patch
---

A catalog create that loses the race for its name is refused, not handed the other create's catalog

**[fix] Two creates of one DuckLake catalog no longer both report created.** `POST /catalogs` checked that the catalog did not exist and then attached it, and DuckLake's attach opens a catalog that exists as readily as it creates one. When a second create of the same name ran its check before the first committed, its attach could open the first's catalog and answer 201 with the first's settings and data path as its own, or fail with DuckDB's raw "Failed to set encryption" error when the two asked for different encryption. Creates of one name now take a lock in the catalog database, so the second waits for the first and is refused 409 `CATALOG_EXISTS`; an attach that meets a catalog something else made after its check is refused the same way when it fails on it or the catalog records other encryption. **Who is affected:** callers that create the same catalog concurrently. **What to do:** nothing; treat the 409 as the catalog existing.
