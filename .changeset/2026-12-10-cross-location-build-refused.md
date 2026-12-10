---
"@malloy-publisher/server": patch
---

A BigQuery build whose reads span two dataset locations is refused at plan

**[api] New `RefusedSource.reason`: `cross_connection_location` (name pending).** A database `#@ persist`, `#(materialize)`, persisted view or query, or rollup on BigQuery whose build reads datasets in two locations (a `US` table joined to an `EU` one) planned cleanly and then failed every build at the warehouse, which reads no query across locations. The plan now reads the location of each dataset a build reads, once per connection and dataset, with the `name=` containers it already read, and refuses such a build, under its mechanism's `*-not-built` warning naming each location and its datasets and advising an `#(extract)` of each side into one database. Publisher never moves a source on its own. A location that cannot be read refuses nothing, a build whose reads are not known (an `.sql()` source) is not checked, and other dialects are not checked. **Who is affected:** a client that switches over `RefusedSource.reason` sees a new value; such a source now answers live rather than failing every build. **What to do:** handle the new value; declare an extract of each side into one database to build the table. See [docs/materialization.md](docs/materialization.md).
