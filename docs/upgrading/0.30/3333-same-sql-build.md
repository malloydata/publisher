---
section: clients
breaking: yes
situation: (0.30.2) A stored source that reads one of two stored sources with the same SQL and different tables, in a build with `buildInstructions` or in Publisher's own run ([#3329](https://github.com/malloydata/publisher/issues/3329))
before: the build can read the other source's table and succeed, with that table's rows. It also does so when the `referenceManifest` names only the other source's table
after: the build reads the table of the source it names. When the `referenceManifest` names only the other source's table, the build fails and names the source whose table is missing
action: name the table of the source that the build reads. The upgrade does not repair a table that was built from the wrong one, and an ordinary run keeps it while it counts as up to date: build it again with `forceRefresh`, or with a new instruction. A stored source that reads or joins both of the two, also through a join that its query does not use, still reads the first one's table for both. So does one that reads only the second when that one joins the first. In these cases, build both tables in the same run
check: Look for two stored sources of a package that have the same SQL and different tables. In the manifest entries of the stored sources that read either, `builtFrom` names the table that each was built from. If it is the other source's, build that stored source again.
---
