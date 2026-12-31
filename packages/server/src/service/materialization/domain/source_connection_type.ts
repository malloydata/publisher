// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which connection types a passthrough read can read a source from, and why
 * a source on a managed catalog that carries author SQL is refused. The
 * types are the configured ones (`postgres`, `duckdb`, `ducklake`, ...),
 * recorded per resolved connection by `service/connections/connection_type.ts`, since a
 * dialect does not tell DuckDB from DuckLake.
 */

/**
 * Source connection types the query passthrough reads, and so the origins an
 * extract build reads: MySQL through DuckDB's `mysql` extension, the others
 * through their warehouse's own. Each one's registry entry must carry a
 * passthrough (`service/connections/types/types.ts`, `FederatedSourceType`).
 */
export const PASSTHROUGH_SOURCE_TYPES = [
   "bigquery",
   "snowflake",
   "postgres",
   "mysql",
] as const;

/** Whether `type` is one of {@link PASSTHROUGH_SOURCE_TYPES}. */
export function isPassthroughSourceType(
   type: unknown,
): type is (typeof PASSTHROUGH_SOURCE_TYPES)[number] {
   return (PASSTHROUGH_SOURCE_TYPES as readonly unknown[]).includes(type);
}

/**
 * Why a source that carries author SQL is refused
 * (`managed_author_sql`) when its table would be built inside a
 * catalog, on a read-write session that runs only SQL Malloy generated: any
 * source on a connection configured `managed`. `cause` names what carries it
 * and where (`authorSqlCause`), so a source refused for a joined source's SQL
 * is told apart from one refused for its own.
 */
export function catalogAuthorSqlMessage(
   source: { name: string; connectionName: string },
   cause: string,
): string {
   return (
      `Source '${source.name}' cannot be materialized: ${cause}, and its ` +
      `connection '${source.connectionName}' is a managed database, whose tables are ` +
      `built inside the catalog by SQL Malloy generates alone: no SQL an ` +
      `author wrote (an .sql() source or a sql_* expression, its own or a ` +
      `joined source's) and no file or URL read as a table. The source is ` +
      `not built and is answered live. Express it in Malloy over the ` +
      `catalog's tables to build it.`
   );
}
