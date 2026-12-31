---
"@malloy-publisher/server": minor
---

The admin API's table PUT refuses a replace that names an existing table in another letter case, rather than renaming the table

**[breaking] A replace `PUT /catalogs/{c}/schemas/{s}/tables/{t}` (no `If-None-Match: *`) that names an existing table in another letter case now answers `409 TABLE_NAME_CASE_CONFLICT` and writes nothing.** This affects admin API clients that PUT a table name differing only in case from the stored one, for example `Orders` against a catalog that holds `orders`. Before, DuckDB resolved the name whatever its case, so the PUT replaced `orders` and left it named `Orders`. The refusal names the stored spelling in its message and in `detail.storedName`; send that name to replace the table. This follows the rule 0.27.0 applies to package names that differ only in case. A create-only PUT still answers `412 TABLE_EXISTS`, and a table that carries a build's ownership mark still answers `409 TABLE_OWNED_ELSEWHERE` first. See `docs/upgrading-to-0.27.md` §2.
