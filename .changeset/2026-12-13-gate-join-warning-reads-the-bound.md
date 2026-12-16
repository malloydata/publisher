---
"@malloy-publisher/server": patch
---

`gate-field-through-join-no-freshness` is cleared by any freshness bound, and says what the bound does

**[fix] The warning follows the current freshness model.** It told an author to declare a window with a live fallback "so a table past that window is answered live", but a table past its window still serves, marked stale, until its bound (`freshness.max`, else twice the window). It was also inconsistent: a window with `refuse` was silent, a window with the retired `stale_ok` (read as `refuse`) warned, and a `freshness.max` alone warned. It is now silent whenever the table has a bound, whatever its fallback, and its message says to declare `freshness.max` so a table past that bound is not read. **What to do:** nothing; a table with only a `freshness.max` no longer warns.
