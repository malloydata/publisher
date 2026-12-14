---
"@malloy-publisher/server": patch
---

The admin table read's rowCount is the table's row count, not an estimate

`GET …/catalogs/{catalog}/schemas/{schema}/tables/{table}`, and the `table` that `PUT …/tables/{table}` answers with, took their `rowCount` from DuckDB's `estimated_size`, which a keyed merge or a replace that deletes rows leaves too high: it reported 5 for a table holding 4. They now report the live row count, read from the catalog's own metadata (the live data files' records less their deleted rows, plus any inlined rows) with no scan, as the table stats route reads it. Only where the catalog cannot account for every delete does the read count the rows, the one case that costs more than a metadata lookup. A load's own `rowCount` was already exact and is unchanged.
