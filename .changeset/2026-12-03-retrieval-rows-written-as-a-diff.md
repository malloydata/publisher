---
"@malloy-publisher/server": patch
---

An index rebuild writes only the retrieval rows that changed

**[fix] A package's index rebuild now updates the stored retrieval rows as a diff, in one transaction per table, instead of deleting them all and inserting them again (pre-existing, 0.18.10 and earlier).** `catalog_nodes`, `catalog_edges`, `dimension_values` and `dimension_value_reads` each insert the rows that are new, rewrite the ones whose content changed, delete the ones that are gone and leave the rest unwritten. The comparison runs in the database (the rebuild's rows are staged and matched with one delete and one insert), so a large package's stored rows are not read back into the server's main thread. A rebuild that fails part-way leaves the previous rows instead of an empty or half-written table. Searches read the same rows as before; the embedding tables are untouched by this write, and their own sync still refreshes a changed row and removes a deleted one. No setting, API or stored layout changes.
