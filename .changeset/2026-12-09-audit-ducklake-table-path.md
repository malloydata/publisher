---
"@malloy-publisher/server": patch
---

A DuckLake table path whose schema name begins with the catalog's name is read under the catalog

**[fix] On a DuckLake connection named `lake`, the table path `lakehouse.orders` is now read as `lake.lakehouse.orders`.** Before, any path whose text began with the connection's name was taken as already naming the catalog, so the table route read the wrong table or none.
