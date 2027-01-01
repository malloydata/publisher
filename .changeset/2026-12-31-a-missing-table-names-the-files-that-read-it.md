---
"@malloy-publisher/server": patch
---

A publish refused for a missing table names the model files that read it

**[fix] The refusal of a strict publish names the model files that read a table that could not be read.** Since 0.31.0 the answer, 424 `INPUTS_REFUSED`, named the table and its connection alone, so the author had to search the package for it. Now it says, for example, `Table "orders" on connection shop, which sales.malloy reads, is gone or could not be read.` A file that only imports such a file is not named. The dry run says the same. A table that only the query of an `#(extract)` reads is named without a file.

**What to do:** nothing. Covers #3574.
