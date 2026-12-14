---
"@malloy-publisher/server": patch
---

`load-table-unreadable` no longer says the database refused the read

**[fix] The finding's `why` matches what the code means since 0.25.1.** It said "The database refused to read the table … a grant was revoked", but since 0.25.1 a refused read is `load-check-incomplete`. `load-table-unreadable` now means a declared type check that failed other than by a missing column or a type mismatch, or an extract refused with no code of its own, and its message and `why` (in `/status` and in a 409 `SOURCE_REFUSED` finding) say so. The code is unchanged. **What to do:** nothing.
