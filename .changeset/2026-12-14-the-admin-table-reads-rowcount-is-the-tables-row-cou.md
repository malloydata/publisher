---
"@malloy-publisher/server": patch
---

The admin table read's rowCount is the table's row count, not an estimate

`GET …/catalogs/{catalog}/schemas/{schema}/tables/{table}`, and the `table` that `PUT …/tables/{table}` answers with, took their `rowCount` from DuckDB's `estimated_size`, which a keyed merge or a replace that deletes rows leaves too high: it reported 5 for a table holding 4. Both now report the live row count, read from the catalog's own metadata (the live data files' records less their deleted rows, plus any inlined rows) with no scan, as the table stats route reads it. When the metadata does not give an exact count (it leaves deletes unaccounted, does not answer, does not list the table, or changed while it was read), the read counts the rows instead, the one case that costs more than a metadata lookup: that scan holds a load slot, as other heavy admin work does, and stops when the client disconnects. `rowCount` is now always present on the table. A load's own `load.rowCount` on the loads route was always exact and is unchanged.
