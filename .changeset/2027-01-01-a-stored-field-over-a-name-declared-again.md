---
"@malloy-publisher/server": patch
---

A stored field over a name that is declared again is answered live

**[fix] Where an extension or a query leaves out or renames a field of a materialized source and declares its name again, a stored field that reads that name is answered live.** Such a field has another value there, so the stored column does not answer for it. The path report says `MISSING_FIELD`. Everything else is answered from the table as before: the fields that do not read the name, the new field itself, and a source where a name is only left out. No table is built again. Before, such a query could give old values, and where an access rule or a `where:` reads such a field, rows that it should leave out. Such a query is slower, as it no longer reads the table. A source with `freshness.fallback="refuse"` answers it live too. **What to do:** upgrade; nothing in the package has to change.
