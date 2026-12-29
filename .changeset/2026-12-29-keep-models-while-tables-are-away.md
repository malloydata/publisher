---
"@malloy-publisher/server": patch
---

The first start after an upgrade from 0.31 keeps the compiled models of stored tables that it cannot read

Without this, a first start on 0.32.0 whose stored tables' database does not answer deletes the compiled models over those tables, though they are still good. They are compiled again once the database is back, while the server is serving.
