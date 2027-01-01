---
"@malloy-publisher/server": patch
---

A stored field over a name that is declared again is answered live

**[fix] Where an extension or a query leaves out or renames a field of a materialized source and declares its name again, a stored field that reads that name is answered live.** Such a field has another value there, so the stored column does not answer for it. The path report says `MISSING_FIELD`. Everything else is answered from the table as before: the fields that do not read the name, the new field itself, and a source where a name is only left out. Before, such a query could give old values, and where an access rule or a `where:` reads such a field, rows that it should leave out. Such a query is slower, as it no longer reads the table. A source with `freshness.fallback="refuse"` answers it live too. A stored table built on top of such a source could have saved an old value or such rows; it is no longer served after the upgrade, and its queries are answered live. **What to do:** upgrade. Queries are then right with no change of the package; the note on such a stored table says how to have it built again. An `#(extract)` that reads such a field keeps serving its old copy until it is built again: **build it again right after the upgrade**, as the note on extracts built from their origin says.
