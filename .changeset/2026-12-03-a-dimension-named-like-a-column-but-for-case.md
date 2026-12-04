---
"@malloy-publisher/server": patch
---

A dimension named like a column but for case no longer fails a stored copy

**[fix] A `#(materialize)` source whose dimension is named like one of its columns, but for case, now builds.** A model that names its fields after its columns (`dimension: scientific_name is SCIENTIFIC_NAME`, or `species_code is SPECIES_CODE` beside `join_one: species with SPECIES_CODE`) wrote both names into the stored table. A `storage=` destination and BigQuery ignore the case of a column's name, so the build failed (`Column name SCIENTIFIC_NAME is ambiguous`, or `duplicate column name`) and every query on the source answered live. A DuckDB table renamed the second column (`scientific_name_1`), so reading one name could read the other's value.

- Where the table cannot hold both names (a `storage=` destination, or a BigQuery, DuckDB, Databricks, Trino, Presto, MySQL or SQL Server table), a computed dimension your source's own `extend` writes is no longer stored when its name equals a column's once case is ignored. A Postgres or Snowflake table holds both, and stores them as before. The served copy keeps its definition and computes it at read from the stored column, so answers are unchanged.
- In an `inline=` join, where the table cannot hold both names, the joined source's column is stored and its dimension named like it is not. A query that reads that dimension is answered live, instead of failing with `Duplicate struct entry name`.
- A dimension inherited from a source it extends (a base, or a stored parent) is not in the served copy's text, so it cannot be computed at read. Where the table cannot hold both, the source now fails the publish (`materialize-invalid`), naming the dimension and how to fix it: rename it where it is declared, or, if it only renames the column, replace it there with `rename: scientific_name is SCIENTIFIC_NAME`. Before, the publish succeeded and the build failed, or, on DuckDB, a query could read the wrong column's value. On a DuckDB table, a pair where one name is only the other under another case (`scientific_name is SCIENTIFIC_NAME`) still builds, since both names read the same values. The check reads the `storage=` destination as written, so it fails the publish even where that destination is not configured.
- A source with such a dimension gets a new table address, so it rebuilds once.
