---
"@malloy-publisher/server": minor
---

A column that became narrower has a warning of its own

**[breaking]** The warning `load-type-field-widened` was also used in two cases where a type holds less than before: a decimal that became the database's default decimal, and a SQL Server `FLOAT` that became `REAL`. They now have the warning `load-type-field-narrowed`. The source answers as before. Any other narrower type is refused, as before.

**What to do.** Where you match on `load-type-field-widened`, also expect `load-type-field-narrowed`: a value may have been rounded.
