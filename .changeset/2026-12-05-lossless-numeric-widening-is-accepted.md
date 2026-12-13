---
"@malloy-publisher/server": patch
---

A keyed load accepts a column widened into an unconstrained `numeric`

**[fix] A keyed load no longer refuses an object whose column moved from an integer or a decimal into an unconstrained `numeric`, or stayed `numeric`, as a `type_change`.** Those moves lose no value, and the load now accepts them. Before, an unconstrained `numeric` was compared as if it held no digits at all, so `INTEGER` → `numeric` and `numeric` → `numeric` were refused. A decimal written with spaces inside its parentheses, as in `decimal( 10, 2 )`, is now read as a decimal. Before, it compared only to the same spelling.

**Who is affected:** loads of objects into a table whose columns include an unconstrained `numeric`, or a decimal spelled with spaces. **What to do:** nothing.
