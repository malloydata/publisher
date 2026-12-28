---
"@malloy-publisher/server": patch
---

A Snowflake `VARIANT`, `OBJECT` or `ARRAY` column no longer refuses its source when its sampled members differ

**[fix]** Malloy learns the members of such a column from a sample of the table's rows, so two reads of an unchanged table can give different members. On 0.30.x a published version's check took that for a change of the table, and queries of the source answered 409 `SOURCE_REFUSED` with the finding `load-type-field-mismatch`. The source now answers as long as the column keeps its Snowflake type. A column that is gone, or that has another Snowflake type, is still refused.
