---
"@malloy-publisher/server": patch
---

A catalog create that fails after making its catalog removes it

A create of a DuckLake catalog through the admin API that failed after its own ATTACH had made the catalog (the cloud storage secret could not be set, say) left that half-made catalog behind, so a retry was refused 409 `CATALOG_EXISTS` until the catalog's schema was dropped by hand. The create now removes the catalog it made before it answers with its failure, so a retry runs again. A catalog it did not make (one made by something else in the meantime) is left as it is.
