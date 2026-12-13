---
"@malloy-publisher/server": patch
---

Publisher's own catalog and metadata reads see every row, not the driver's first ten

**[fix] Internal reads no longer stop at ten rows (pre-existing).** A Malloy connection returns at most 10 rows from a statement unless told otherwise, on DuckDB (and so DuckLake and MotherDuck) and BigQuery, and several reads Publisher makes for itself passed no limit. Each now reads its whole result, or fails with an error when it holds more than 100,000 rows, rather than act on part of it. What changes:

- **A managed DuckLake connection's reads through a storage destination** check every file of a table and every table named, so a table with more than ten files is checked in full, and a read of more than ten tables is no longer refused.
- **A managed DuckLake connection's storage scope** is built from every schema the catalog records, and from its recorded `data_path` however many settings the catalog holds.
- **A DuckLake table's partition spec** reads every key.
- **An incremental database build on DuckDB or BigQuery** reads every column of its target table and of its delta, so a table of more than ten columns no longer reads as reshaped and rebuilt in full on each refresh, and a widened column past the tenth is caught.
- **An inlined join's key type check** reads every key of a composite key of more than five columns.
- **A DuckDB connection's attach** finds a database already attached after ten others.
- **A stored DuckDB or DuckLake table's collation** reads every table of its name, so a `COLLATE` on the eleventh is no longer missed and the table no longer reads as comparing bytes.

**[change] An internal read past 100,000 rows fails.** It fails with an error naming the limit, and where the read decides whether a table may be read, the table is refused. No read Publisher makes is expected to reach it; a DuckLake table of more than 100,000 data files read through a managed connection would.
