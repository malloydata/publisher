---
"@malloy-publisher/server": patch
---

A stored build on a managed DuckLake connection writes with the storage destination's credentials

**[fix] A `#(materialize)` or `#@ persist` source on a `managed` DuckLake connection builds when the connection's catalog role only reads.** In 0.19.0 its build attached the managed connection itself read-write, so a connection given a read-only catalog role for serving failed every build with `permission denied for table ducklake_snapshot`, and the source answered live. Its drops and ownership marks failed the same way. Now the build, the mark and the drop write with the catalog and storage credentials of the storage destination over the same catalog. The table still lands where 0.19.0 put it: the catalog's `main`, or a `readableSchemas` schema, served by the ordinary binding. The destination's `destinationSchema` and data path are never used: with no `bucketUrl` on the connection, files land under the path the catalog recorded. A failed build's recorded reason is redacted against the destination's secrets too.

- With no storage destination over the catalog, the connection's own credentials are used, as before.
- With more than one, Publisher uses the one that also states the connection's data path when exactly one does, and never picks by name. Otherwise that source alone is refused at build time, with `refused: true` and the new `refusalReason` `managed_build_destination_ambiguous`. Its message names the destinations, and the rest of the run builds. The new value is added to the open set of `RefusedSource.reason` in the v0 spec and of `SourceFailure.reason` (`MANAGED_BUILD_DESTINATION_AMBIGUOUS`) in the v1 spec.

**For one release only, an instruction that names a destination is accepted.** A `BuildInstruction.destination` on an instruction for a stored source on a managed connection is ignored with a server warning, and counted on `publisher_deprecated_usage_total{feature="build_instruction_destination"}`, instead of failing the run with 400. A destination on any other stored table's instruction is still a 400. This tolerance is removed in the release after next.

**What hosts should do:**

- Keep the writing catalog role on the storage destination over the managed connection's catalog, and give the managed connection the reading one. Keep exactly one destination over each managed catalog.
- Stop sending `destination` for stored tables once every replica runs this release.
- To drop a table an earlier release built in a destination's schema, call `DELETE …/packages/{pkg}/storageDestinations/{destination}/materializedTables/{table}?materializationId=<the run that built it>` while that run's record exists. Archiving or deleting the version that built it reclaims it too. Once no run record names the table, drop it through your own catalog access. See [materialization.md](../docs/materialization.md#connections-that-cannot-write).
