---
"@malloy-publisher/server": patch
---

The admin table read's rowCount is the table's row count, not an estimate

`GET …/catalogs/{catalog}/schemas/{schema}/tables/{table}`, and the `table` that `PUT …/tables/{table}` answers with, took their `rowCount` from DuckDB's `estimated_size`, which a keyed merge or a replace that deletes rows leaves too high: it reported 5 for a table holding 4. The GET now reports the live row count, read from the catalog's own metadata (the live data files' records less their deleted rows, plus any inlined rows) with no scan, as the table stats route reads it. The PUT answers with the count its load took when it committed. `rowCount` is now always present on the table. A load's own `load.rowCount` on the loads route was always exact and is unchanged.

The GET counts the rows by scanning the table only when the metadata gives no exact count (it leaves deletes unaccounted, does not answer, or does not list the table) or when the table changed while the metadata was read. That scan holds a load slot, as other heavy admin work does, and stops when the client disconnects, so a GET can be refused with 503 `LOAD_BUSY` when the scan is needed and the load slot stays busy. So can a keyed `PUT` that replays a copy which had already committed, since it has no load count to answer with; the copy is committed and sending it again is safe.
