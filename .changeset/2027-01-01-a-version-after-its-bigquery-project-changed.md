---
"@malloy-publisher/server": patch
---

A published version goes on with its own tables when its BigQuery connection names another project

**[fix] A version that names a BigQuery table with `.table()` and without its project (`bq.table('dataset.orders')`) goes on reading the table in the project it was published over, also after an upgrade, when the connection's project was edited since.** Before, after an upgrade, some such versions did not load, and others loaded and read the other project, so a value or a total could come from there. This holds for a version whose tables Publisher recorded itself, on 0.31.0 or later.

While the connection names another project than the one that such a version reads:

- **Nothing is built for the version, its extracts included.** A run fails and says "Set the connection's project back, or publish a new version." (for a version published while the connection named no project: "Publish a new version."). A stored table that was built before the edit is not used, so its queries run on the database and are slower.
- **A model file that reads a table which the version's record lacks is refused, and so is a file that imports it.** Before, the first query of such a file moved the version to the other project. The version's other files answer.

**A version that still read the project it was published over stays there after this upgrade. A version that an earlier release had already moved to the other project stays on the other project.** It reads the tables there, and its runs build from them. Setting the connection's project back does not reliably move it back. Publish a new version, with the connection on the project that you want.

As before are a table that is named inside `.sql()`, a version whose tables an older release recorded, and a version whose contract its host names by `contractLocation`. What an `#(extract)` answers from is as before: its copy is found by the project that the connection names now. Where no copy was built for that project, its queries answer 409 `SOURCE_REFUSED` until the connection's project is set back, or a new version is published and its extracts are built.

**What to do:** upgrade. To build again, or to have a refused file back, set the connection's project back. A version published while the connection named no project can only be published again. To read the tables of the other project, publish a new version. If you edited a BigQuery connection's project and upgraded after that, check which project such a version reads, and the values that you took from it. If it reads the wrong one, publish a new version.
