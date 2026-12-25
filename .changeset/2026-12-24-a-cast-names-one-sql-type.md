---
"@malloy-publisher/server": patch
---

A cast to a native SQL type names one type

The type in a cast such as `x::'decimal(38,9)'` must read as one SQL type, with its parameters, array brackets or fields, on every database. Anything else is a compile error: a 400 for a query, and a load error for a package. Real type names compile as before.

On BigQuery, a cast to a record type takes only field names of letters, digits and underscores, the ones BigQuery reads without quotes.

**What to do:** if a package no longer loads with `Cast type … is invalid`, write one type name in the cast the error quotes; with `Field name … is invalid`, rename the field in the cast. `--check --config <file>` checks every package before you upgrade a server.
