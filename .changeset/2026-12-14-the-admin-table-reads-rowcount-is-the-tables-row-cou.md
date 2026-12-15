---
"@malloy-publisher/server": patch
---

The admin table read's rowCount is the table's live row count, not an estimate

`GET …/catalogs/{catalog}/schemas/{schema}/tables/{table}`, and the `table` that `PUT …/tables/{table}` answers with, took their `rowCount` from DuckDB's `estimated_size`, which a keyed merge or a replace that deletes rows leaves too high: it reported 5 for a table holding 4. The GET now reports the live row count, read from the catalog's own metadata (the live data files' records less their deleted rows, plus any inlined rows) in one snapshot, with no scan, as the table stats route reads it. The PUT answers with the count its load took when it committed. `rowCount` stays optional: it is present when the catalog's metadata gives it exactly, and absent when the metadata does not account for every row. A load's own `load.rowCount` on the loads route was always exact and is unchanged.
