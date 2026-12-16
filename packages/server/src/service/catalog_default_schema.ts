// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The schema a DuckLake connection's catalog role keeps an unnamed
 * metadata schema in: its default schema (`current_schema()`, the first
 * schema of its `search_path` that exists), which is where DuckLake writes
 * its metadata tables when `metadataSchema` is unset. One catalog read, in
 * the session broker's `metadata` lane on the catalog database
 * (docs/database-sessions.md), so the broker may turn it away
 * (`ConnectionPoolExhaustedError`): the overlap check reads that as a check
 * that did not finish, never as a refusal
 * (destination_overlap.ts, refuseResolvedDestinationSchema).
 */

import type { ClientConfig } from "pg";
import type { components } from "../api";
import { sessionBrokerRefusal } from "../errors";
import { logger } from "../logger";
import { refuseResolvedDestinationSchema } from "./destination_overlap";
import { buildPgConnectionString, pgClientConfig } from "./postgres_conninfo";
import { brokeredPgPool } from "./sessions/postgres_sessions";
import { withSessionLane } from "./sessions/scope";

type ApiConnection = components["schemas"]["Connection"];

/** The `application_name` path of the read, in pg_stat_activity. */
const PATH = "destination-overlap";

/**
 * `connection`'s catalog role's default schema. Throws when the read does not
 * answer, or answers no schema (a `search_path` naming none that exists).
 */
export async function readCatalogDefaultSchema(
   connection: ApiConnection,
   environment?: string,
): Promise<string> {
   const pg = connection.ducklakeConnection?.catalog?.postgresConnection;
   if (!pg) throw new Error("no catalog database");
   const name = connection.name ?? "";
   const { plaintextFallback, ...config } = pgClientConfig(
      `Connection '${name}'`,
      buildPgConnectionString(pg, { name, applyConnectionOptions: false }),
   );
   const read = async (ssl: ClientConfig["ssl"]) => {
      const pool = brokeredPgPool({
         connectionName: name,
         clientConfig: { ...config, ssl, application_name: "publisher" },
         setup: async () => undefined,
         ...(environment !== undefined ? { environment } : {}),
      });
      try {
         const result = await withSessionLane("metadata", PATH, () =>
            pool.query("SELECT current_schema() AS schema"),
         );
         const rows = (Array.isArray(result) ? result[0] : result)?.rows;
         const schema = rows?.[0]?.schema;
         if (typeof schema !== "string" || schema === "") {
            throw new Error("the catalog role has no default schema");
         }
         return schema;
      } finally {
         await pool.end().catch(() => undefined);
      }
   };
   try {
      return await read(config.ssl);
   } catch (error) {
      // libpq's `prefer`: plaintext only when the server refuses TLS.
      if (plaintextFallback && /does not support SSL/i.test(String(error))) {
         return read(false);
      }
      throw error;
   }
}

/** Whether a failed {@link readCatalogDefaultSchema} was this server's session broker turning it away. */
export function isBrokerRefusedSchemaRead(error: unknown): boolean {
   return sessionBrokerRefusal(error) !== undefined;
}

/**
 * The overlap refusals (refuseListedDestinationSchema) on the metadata
 * schemas `connections` and `destinations` resolve to, reading a catalog
 * role's default schema where one is unset: throws the refusal, as the
 * declared check does. A pair whose read did not answer is logged as a
 * check that did not finish and left to the next load or update.
 */
export async function refuseResolvedOverlap(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
   environment: string,
): Promise<void> {
   const unresolved = await refuseResolvedDestinationSchema(
      connections,
      destinations,
      (connection) => readCatalogDefaultSchema(connection, environment),
      isBrokerRefusedSchemaRead,
   );
   for (const pair of unresolved) {
      logger.warn(
         "The storage-destination overlap check did not finish: the catalog read of a default metadata schema did not answer, so the pair is checked again on the next load or update",
         {
            environmentName: environment,
            connection: pair.connection,
            destinationName: pair.destination,
            brokerRefused: pair.brokerRefused,
         },
      );
   }
}
