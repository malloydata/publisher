// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Data only (the image's prod-deps stage copies this file). These are the
// packages the bundle loads from node_modules at run time, so all the image
// installs. A package read at run time through createRequire belongs here too:
// build.ts fails when the bundle loads one that is not listed.
// The target: packages/server `dependencies` equal this list, the packages the
// bundle inlines becoming devDependencies. Once that holds, the image's prune
// shrinks to NOT_SHIPPED plus the libc filter.
export const EXTERNALS: readonly string[] = [
   "@malloydata/db-duckdb",
   // The DuckDB engine binding (used by the storage layer). Externalized,
   // not bundled, because its loader require()s platform-specific native
   // .node files for every OS via a runtime switch; the bundler can't
   // statically resolve the ones absent on the build host. Left as a
   // runtime require resolved from node_modules, like the Malloy drivers.
   "@duckdb/node-api",
   "@duckdb/node-bindings",
   "@malloydata/malloy",
   // Externalized alongside malloy itself: malloy loads its own copy of the
   // tag parser at runtime, so bundling a second one ships two independent
   // copies of the same Tag implementation in every entrypoint.
   "@malloydata/malloy-tag",
   "@malloydata/malloy-sql",
   "@malloydata/render",
   "@malloydata/db-bigquery",
   "@malloydata/db-mysql",
   "@malloydata/db-postgres",
   // pg's optional native binding, required only when `native` is asked for; never installed.
   "pg-native",
   "@malloydata/db-snowflake",
   "@malloydata/db-sqlserver",
   // The connector's own mssql (and its tedious): the session broker's pool
   // subclasses mssql's, and mssql matches parameter types by identity, so
   // the server and the connector must load the one copy.
   "mssql",
   "tedious",
   "@malloydata/db-trino",
   "@malloydata/db-databricks",
   // The driver db-databricks installs, which nobody declares: an extract's
   // build reads a Databricks origin on a session of its own through it
   // (src/service/materialization/run/databricks_build_session.ts). Declaring it would
   // re-hoist apache-arrow across the lockfile.
   "@databricks/sql",
   "@google-cloud/storage",
   "@azure/identity",
   "@azure/storage-blob",
];
