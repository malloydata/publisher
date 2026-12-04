---
"@malloy-publisher/server": patch
---

A dimension named like a column but for case no longer fails a stored copy

**[fix] A `#(materialize)` source whose dimension is named like one of its columns, but for case, now builds.** A model that names its fields after its columns (`dimension: scientific_name is SCIENTIFIC_NAME`, or `species_code is SPECIES_CODE` beside `join_one: species with SPECIES_CODE`) wrote both names into the stored table. DuckDB, a `storage=` destination and BigQuery ignore the case of a column's name, so the build failed (`Column name SCIENTIFIC_NAME is ambiguous`, or `duplicate column name`) and every query on the source answered live.

- A computed dimension your source's own `extend` writes is no longer stored when its name equals a column's once case is ignored. The served copy keeps its definition and computes it at read from the stored column, so answers are unchanged.
- In an `inline=` join, the joined source's column is stored and its dimension named like it is not. A query that reads that dimension is answered live, instead of failing with `Duplicate struct entry name`.
- A dimension inherited from a base is stored as before, so on such a destination its build still fails. Declare it in the materialized source's own `extend` instead.
- A source with such a dimension gets a new table address, so it rebuilds once.
