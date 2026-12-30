---
"@malloy-publisher/server": patch
---

The first start after an upgrade from 0.31 keeps the compiled models of stored tables that it cannot read

If the database of your stored tables does not answer at the first start of 0.32.0, the compiled models over those tables are kept, so they are not compiled again once it is back.
