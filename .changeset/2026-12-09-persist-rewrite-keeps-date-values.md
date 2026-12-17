---
"@malloy-publisher/server": patch
---

The `#(materialize)` rewrite of a keyed `#@ persist` keeps a date a date

**[fix] The `#(materialize)` line a `deprecated-persist-keys` or `persist-retired-key` finding offers writes a date value as a date (`@2024-01-01T00:00:00.000Z`).** It wrote it as a quoted string, so pasting the rewrite changed the value's type. String values are quoted as MOTLY quotes them. **What to do:** nothing; a rewrite already pasted with a quoted date can be corrected by hand.
