---
"@malloy-publisher/server": patch
---

A stored source is built from the table of the stored source it reads, also when another has the same SQL

When two stored sources on one connection had the same SQL and different tables, a stored source built over the second one was built from the first one's table. Its rows were wrong when the two tables held different rows, for example because only one of them had just been rebuilt ([#3329](https://github.com/malloydata/publisher/issues/3329)).

**[breaking] A build with `buildInstructions` now fails when its `referenceManifest` names only the other source's table.** Before, the build used that table and reported nothing. The failure names the source whose table is missing. **What to do:** send the table of the source that the build reads.

**Tables that are already built:** an upgrade rebuilds none of them, and no table's address changes. To find a table that was built from the wrong one, look at its entry in the run's manifest: `builtFrom` lists the tables that its build read. Run a build with `forceRefresh` to correct it.

**Known limits:**

- When a stored source reads or joins both of the two, also through a join that its query does not use, its build still reads the first one's table for both. The same applies when it reads only the second one and that one joins the first. Its rows can be wrong if one of the two tables is newer. To avoid that, build both of them in the same run, or, when their definitions are the same, give both the same `name=` and the same `freshness` settings.
- A stored source that only joins another stored source is still built when a column of that one's table was given another type outside Publisher, for example by an `ALTER TABLE`, as in 0.30.0. A stored source built directly over such a table, and a stored view, query or rollup over it, is refused, unless the same run rebuilds that table first.
