// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The connection-type registry: one entry per type a connection can be
 * configured as, each in a module of its own. The record is total over
 * {@link ConnectionType}, so a new type does not compile until it has an
 * entry.
 *
 * Keyed by the configured type, never by Malloy's dialect name: see
 * `types.ts`. Looked up with `Object.hasOwn`, so a type string that happens
 * to name an `Object.prototype` member (`constructor`, `toString`) is no
 * entry.
 */

import { BIGQUERY } from "./bigquery";
import { DATABRICKS } from "./databricks";
import { DUCKDB } from "./duckdb";
import { DUCKLAKE } from "./ducklake";
import { MOTHERDUCK } from "./motherduck";
import { MYSQL } from "./mysql";
import { POSTGRES } from "./postgres";
import { PUBLISHER } from "./publisher";
import { SNOWFLAKE } from "./snowflake";
import { SQLSERVER } from "./sqlserver";
import { TRINO } from "./trino";
import { refuseUnreadableSecret } from "../unreadable_secret";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type {
   ConnectionDialect,
   ConnectionType,
   FederatedHandle,
   FederatedSourceType,
   FederationConfig,
   FederationDeps,
} from "./types";

export { catalogHash } from "./ducklake_inlining";
export type {
   ConnectionType,
   CoreConnectionEntry,
   FederatedSourceType,
} from "./types";

/** Every connection type's entry. */
export const CONNECTION_DIALECTS: {
   readonly [T in ConnectionType]: ConnectionDialect<T>;
} = Object.freeze({
   postgres: POSTGRES,
   bigquery: BIGQUERY,
   snowflake: SNOWFLAKE,
   trino: TRINO,
   databricks: DATABRICKS,
   mysql: MYSQL,
   sqlserver: SQLSERVER,
   duckdb: DUCKDB,
   motherduck: MOTHERDUCK,
   ducklake: DUCKLAKE,
   publisher: PUBLISHER,
});

/** `type` as a registered connection type, or undefined for any other value. */
export function registeredConnectionType(
   type: unknown,
): ConnectionType | undefined {
   return typeof type === "string" && Object.hasOwn(CONNECTION_DIALECTS, type)
      ? (type as ConnectionType)
      : undefined;
}

/** The registry entry for `type`, or undefined for an unregistered one. */
export function connectionDialectOf(
   type: unknown,
): ConnectionDialect | undefined {
   const registered = registeredConnectionType(type);
   return registered === undefined
      ? undefined
      : CONNECTION_DIALECTS[registered];
}

/**
 * Establish a source warehouse's credentials on a build-scoped DuckDB session so
 * a native passthrough (`bigquery_query`/`snowflake_query`/`postgres_query`)
 * can push the compiled SELECT to it. Runs only on the transient build session:
 * source credentials are never set on the serve connection nor persisted.
 * BigQuery and Snowflake need only a SECRET; Postgres needs an ATTACH whose
 * alias the function references.
 *
 * @returns the {@link FederatedHandle} the caller passes to `wrapPassthrough`.
 * @throws for a source type without a native passthrough, or missing/invalid
 *   credentials, so a build fails loud rather than producing a wrong table.
 */
export async function federateSourceForPassthrough(
   connection: DuckDBConnection,
   sourceType: FederatedSourceType,
   config: FederationConfig,
   deps: FederationDeps = {},
): Promise<FederatedHandle> {
   const passthrough = connectionDialectOf(sourceType)?.passthrough;
   if (passthrough === undefined) {
      throw new Error(
         `No native query-passthrough for source type '${String(sourceType)}'`,
      );
   }
   // Read from the stored config, not through the source's lookup.
   refuseUnreadableSecret(config.name, config);
   return passthrough.federate(connection, config, deps);
}
