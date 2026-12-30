---
"@malloy-publisher/server": patch
---

A publish says when the type of a column that it reads changed

The answer to a publish has the new package warning `load-input-type-changed` when a column of a table or of a `.sql()` text has another type than in the version published last before it. There is one warning for each such table or text, with the columns and both types. Publisher compares the input contracts of the two versions and reads no database for it. A package's first version has no such warning, and neither has a version while its contract, or that of the version before it, is not whole. The publish succeeds as before, and a dry run, a reload and a read of the package do not have the warning.
