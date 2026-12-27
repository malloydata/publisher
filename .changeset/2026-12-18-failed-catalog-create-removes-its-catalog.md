---
"@malloy-publisher/server": patch
---

A catalog create that fails after making its catalog removes it

A create of a DuckLake catalog through the admin API that failed after its own ATTACH had made the catalog (the cloud storage secret could not be set, say) left that half-made catalog behind, so a retry was refused 409 `CATALOG_EXISTS` until the catalog's schema was dropped by hand. The create now removes the catalog before it answers with its failure, so a retry runs again, but only a catalog that records the encryption the create asked for and has never held a table. A catalog that holds a table, records other encryption, or whose settings cannot be read is left as it is, with a warning, and the create's own error is returned. Creates through the admin API run one at a time, but a catalog made outside it (by another tool, or by a read-write DuckLake attach that creates a missing catalog) in the moment between the create's check and its ATTACH, matching that encryption and still holding no table, is indistinguishable and is removed too: only its settings and empty schemas are lost.
