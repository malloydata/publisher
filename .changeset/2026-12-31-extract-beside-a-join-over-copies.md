---
"@malloy-publisher/server": patch
---

An `#(extract)` is built again when its file joins it to a table of its destination

Since 0.30.1 such an extract was refused: `could not be compared with its live query (it does not compile), and is not built until it is`. So was an extract that copies it. The comparison compiled the whole file with the extract read from its origin, where a source that joins the extract to a table of the destination database, or to an extract of another origin, joins two connections and does not compile. The other extracts of that file were built.

The extract's own query is now compared with the rest of the file reading copies, as the file is served. An extract whose own query differs from its live query, depends on its caller, or does not compile is still refused.
