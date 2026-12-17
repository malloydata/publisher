---
"@malloy-publisher/server": patch
---

An extract generation with no rows is confirmed in a destination schema whose name DuckLake quotes

A build confirms the generation it committed by the snapshot that changed its table, and the binding binds it the same way. A generation with no rows inserts nothing, so its commit names its table only by name, and DuckLake quotes a part of that name that needs it (`"my-extracts".orders__x…__g1`). The name was matched unquoted, so in a `destinationSchema` such as `my-extracts` every empty generation failed `extract-generation-unconfirmed`, the next build tried the next generation, and readers waited on `EXTRACT_AWAITING_BUILD`. Both forms are now matched. A confirmation that fails now logs why (the read's error code, or how many tagged snapshots it found and how many changed the table).
