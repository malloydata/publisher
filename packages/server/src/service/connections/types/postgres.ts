// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The `postgres` connection type's registry entry (Redshift connects as it). */

import {
   buildPgConnectionString,
   buildPostgresConnectionString,
   buildProxiedPgAttachString,
   capPostgresAttachPool,
   createPgAttachSecret,
   withUtcSessions,
} from "../postgres_conninfo";
import { randomBytes } from "crypto";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { redactSecrets } from "../../../redaction";
import { externalEnv } from "../../../settings/external";
import { errMessage } from "../../../utils";
import { ConnectionError } from "../../../errors";
import {
   escapeSQL,
   installAndLoadExtension,
} from "../../duckdb/duckdb_session_setup";
import { openProxy, type ProxyEndpoint } from "../proxy";
import { runSQLBounded } from "../../core/bounded_sql";
import { quoteIdentifier } from "../../core/quoting";
import type { Connection } from "@malloydata/malloy";
import { standardizeRunSQLResult } from "../gcs_s3_utils";
import { runIntrospectionSQL, sqlLiteralForType } from "../introspection_sql";
import {
   groupColumnRowsIntoTables,
   sqlInFilter,
   withIntrospectionFailure,
} from "../introspection_helpers";
import {
   attributesOf,
   type ApiConnection,
   type ApiSchema,
   type ApiTable,
   type AttachedDatabase,
   type ConnectionDialect,
   type CoreConnectionEntry,
   type FederatedHandle,
   type FederationConfig,
   type FederationDeps,
   type NamedConnection,
} from "./types";
import {
   attachEnvironmentOf,
   type AttachReservation,
   holdAttachReservation,
   reservePostgresAttach,
} from "../../sessions/duckdb_attach";

export const POSTGRES: ConnectionDialect<"postgres"> = Object.freeze({
   type: "postgres",
   attributes: attributesOf("postgres", {
      isPool: true,
      canStream: true,
   }),
   coreEntry: buildPostgresEntry,
   introspector: Object.freeze({
      schemas: getSchemasForPostgres,
      tables: listTablesForPostgres,
   }),
   attached: Object.freeze({
      attach: attachPostgres,
      test: testAttachedPostgres,
   }),
   passthrough: Object.freeze({
      federate: federatePostgres,
      wrap: wrapPostgres,
   }),
});

function buildPostgresEntry(connection: NamedConnection): CoreConnectionEntry {
   const postgresConnection = connection.postgresConnection;
   return {
      is: "postgres",
      host: postgresConnection?.host,
      port: postgresConnection?.port,
      username: postgresConnection?.userName,
      password: postgresConnection?.password,
      databaseName: postgresConnection?.databaseName,
      connectionString: postgresConnection
         ? buildPostgresConnectionString(postgresConnection, {
              applySslmode: !connection.proxy,
           })
         : undefined,
   };
}

async function attachPostgres(
   connection: DuckDBConnection,
   attachedDb: AttachedDatabase,
): Promise<void> {
   if (!attachedDb.postgresConnection) {
      throw new Error(
         `PostgreSQL connection configuration missing for: ${attachedDb.name}`,
      );
   }
   // Before any SQL is built: an empty alias emits `AS ""`, which DuckDB
   // rejects at a position after the DSN literal, and that error truncates the
   // redactor's anchor away.
   if (!attachedDb.name) {
      throw new Error("Attached database name is required");
   }

   await installAndLoadExtension(connection, "postgres");

   const config = attachedDb.postgresConnection;
   const attachString: string = buildPgConnectionString(config, {
      name: attachedDb.name,
      applyConnectionOptions: true,
   });

   // A long-lived attach: a reservation of the DuckDB connection's own,
   // held until the attach is detached or its connection closes.
   const environment = attachEnvironmentOf(connection);
   const reservation = await reservePostgresAttach({
      connectionName: connection.name,
      target: config,
      kind: "long-lived",
      ...(environment !== undefined ? { environment } : {}),
   });
   let attached = false;
   try {
      const { path: attachPath, secret } = await createPgAttachSecret(
         connection,
         attachedDb.name,
         attachString,
      );
      const attachCommand = `ATTACH '${escapeSQL(attachPath)}' AS ${quoteIdentifier(attachedDb.name, "duckdb")} (TYPE postgres, READ_ONLY${secret ? `, SECRET ${secret}` : ""});`;
      await connection.runSQL(attachCommand);
      attached = true;
      await capPostgresAttachPool(
         connection,
         attachedDb.name,
         reservation.sessions,
      );
   } catch (err) {
      // Attached but not capped: detached, so the next attach run attaches
      // it again, capped and reserved, rather than finding it attached. Its
      // session stays counted until the catalog is gone: given back after
      // the DETACH, or, when the DETACH fails, held with the connection
      // (released when it closes) and logged.
      if (attached) {
         let detached = false;
         try {
            await connection.runSQL(
               `DETACH DATABASE IF EXISTS ${quoteIdentifier(attachedDb.name, "duckdb")};`,
            );
            detached = true;
         } catch (detachError: unknown) {
            logger.warn(
               "Could not detach an attached Postgres database whose session cap failed; its session stays counted",
               {
                  attachedDatabase: attachedDb.name,
                  code: errorCodeOf(detachError),
               },
            );
         }
         if (!detached) {
            holdAttachReservation(connection, attachedDb.name, reservation);
            throw err;
         }
      }
      reservation.release();
      throw err;
   }
   holdAttachReservation(connection, attachedDb.name, reservation);
   logger.info(`Successfully attached PostgreSQL database: ${attachedDb.name}`);
}

/** The probe a connection test runs on an attached Postgres database. */
async function testAttachedPostgres(
   duckdbConnection: DuckDBConnection,
   name: string,
): Promise<void> {
   await duckdbConnection.runSQL(
      `SELECT schema_name FROM information_schema.schemata WHERE catalog_name = '${escapeSQL(name)}' LIMIT 1`,
   );
   logger.info(`Attached Postgres database test passed: ${name}`);
}

/**
 * The prefix of every alias a federated source is attached under in a build
 * session: see {@link federatedSourceAlias}.
 */
export const FEDERATED_SOURCE_ALIAS_PREFIX = "__publisher_source_";

/**
 * A fresh alias to attach one federated source under in a build session: the
 * reserved prefix and 96 random bits, minted per federation.
 *
 * Never the connection's name. The build session also holds the storage
 * destination, attached under the destination's name, and connection and
 * destination names are separate namespaces that may coincide. A source
 * attached under its connection's name would then contend with the
 * destination for one database name in the session (and for the credential
 * secret named from it), and only the order and modes of the two attaches
 * would decide whether that fails or substitutes one database for the other.
 * A random alias is a name no configuration can choose, and the attach is a
 * plain ATTACH, so even an impossible collision fails rather than replacing
 * anything. The alias is internal: messages show the connection's name
 * ({@link FederatedHandle.privateAlias}).
 */
export function federatedSourceAlias(): string {
   return `${FEDERATED_SOURCE_ALIAS_PREFIX}${randomBytes(12).toString("hex")}`;
}

/**
 * `error` with each occurrence of the internal `alias` in its message shown as
 * the connection's `name`, so a failure names what the user configured.
 */
export function showAliasAsConnection(
   error: unknown,
   alias: string,
   name: string,
): unknown {
   if (error instanceof Error && error.message.includes(alias)) {
      error.message = error.message.split(alias).join(name);
   }
   return error;
}

async function federatePostgres(
   connection: DuckDBConnection,
   config: FederationConfig,
   deps: FederationDeps = {},
): Promise<FederatedHandle> {
   const pg = config.postgresConnection;
   if (!pg) {
      throw new Error(
         `PostgreSQL connection configuration missing for: ${config.name}`,
      );
   }

   await installAndLoadExtension(connection, "postgres");

   // The raw alias is the postgres_query handle; the ATTACH identifier is
   // quoted as well.
   const alias = federatedSourceAlias();

   // A proxied connection is reached only through the SSH tunnel, as on the
   // query path (buildProxiedPostgresConnection). The tunnel is build-scoped,
   // closed by the handle's `close`. It is opened inside the try so any throw
   // before the handle is returned closes it here; otherwise the listener is
   // stranded for the life of the process.
   let endpoint: ProxyEndpoint | undefined;
   let reservation: AttachReservation | undefined;
   let federated = false;
   try {
      // The sessions the attach opens come from the connection's `build`
      // pool, with its own statement's beside them, for as long as the
      // build holds it.
      reservation = await reservePostgresAttach({
         connectionName: config.name,
         target: pg,
         kind: "build",
         ...(config.poolSizes ? { poolSizes: config.poolSizes } : {}),
      });
      let attachString: string;
      if (config.proxy) {
         if (!pg.host || !pg.port) {
            // validateConnectionShape requires both; guard so the tunnel target
            // is never undefined.
            throw new Error(
               `Connection proxy on '${config.name}' requires explicit host and port on the postgres connection.`,
            );
         }
         endpoint = await (deps.openProxy ?? openProxy)(config.proxy, {
            host: pg.host,
            port: pg.port,
         });
         attachString = buildProxiedPgAttachString(config.name, pg, endpoint);
      } else {
         attachString = buildPgConnectionString(pg, {
            name: config.name,
            applyConnectionOptions: true,
         });
      }
      logger.info(
         `Federating Postgres source '${config.name}' for passthrough${endpoint ? " through its SSH proxy" : ""}: ${redactSecrets(attachString, "operator")}`,
      );
      // A plain ATTACH under a fresh alias (federatedSourceAlias): it can
      // replace nothing already attached, the destination least of all.
      // Isolation between builds and tenants comes from each build's private
      // DuckDB instance (createIsolatedBuildSession), which also scopes the
      // bigquery/snowflake secrets.
      const { sessions } = reservation;
      const attach = async (conninfo: string) => {
         const { path: attachPath, secret } = await createPgAttachSecret(
            connection,
            alias,
            conninfo,
            `Connection '${config.name}'`,
         );
         await connection.runSQL(
            `ATTACH '${escapeSQL(attachPath)}' AS ${quoteIdentifier(alias, "duckdb")} (TYPE postgres, READ_ONLY${secret ? `, SECRET ${secret}` : ""});`,
         );
         federated = true;
         await capPostgresAttachPool(connection, alias, sessions);
      };
      await attach(attachString);
      let zone: string | undefined;
      try {
         zone = await attachedTimeZone(connection, alias);
      } catch (error) {
         const said = redactSecrets(errMessage(error), "operator");
         if (!isRefusedRead(error, deps)) {
            throw new ConnectionError(
               `Could not read the time zone of the sessions of Postgres connection '${config.name}': ${said}`,
            );
         }
         // A build that worked before its zone was read goes on as it did.
         logger.warn(
            "Could not read the time zone of a build's Postgres sessions; if it is not UTC, the copy can hold other rows than the live query",
            {
               code: "postgres_build_time_zone_unread",
               connection: config.name,
               error: said,
            },
         );
      }
      if (zone !== undefined && !isUtc(zone)) {
         logger.info(
            "A build reads Postgres in UTC, which is not its sessions' own time zone",
            {
               code: "postgres_build_session_in_utc",
               connection: config.name,
               timeZone: zone,
            },
         );
         await connection.runSQL(
            `DETACH DATABASE ${quoteIdentifier(alias, "duckdb")};`,
         );
         federated = false;
         await attachInUtc(zone, config.name, async () => {
            await attach(withUtcSessions(attachString));
            return attachedTimeZone(connection, alias);
         });
      }
   } catch (e) {
      // Attached but not capped: its catalog is detached before its session
      // is given back, so no statement is admitted into a session DuckDB
      // may still hold. The build's session is disposed right after; a
      // DETACH that fails is logged, and the reservation goes with it.
      if (federated) {
         try {
            await connection.runSQL(
               `DETACH DATABASE IF EXISTS ${quoteIdentifier(alias, "duckdb")};`,
            );
         } catch (detachError: unknown) {
            logger.warn(
               "Could not detach a build's Postgres attach whose session cap failed",
               { connection: config.name, code: errorCodeOf(detachError) },
            );
         }
      }
      reservation?.release();
      // The federation error propagates; a tunnel that fails to close outlives
      // the build, so it is logged rather than lost.
      await endpoint
         ?.close()
         .catch((closeErr) =>
            logger.warn(
               `Failed to close the SSH proxy opened for Postgres source '${config.name}' after its federation failed: ${String(closeErr)}`,
            ),
         );
      throw showAliasAsConnection(e, alias, config.name);
   }
   return {
      handle: alias,
      sourceType: "postgres",
      privateAlias: alias,
      close: async () => {
         reservation!.release();
         await endpoint?.close();
      },
   };
}

/** The time zone of the sessions that `alias`'s attach opens. */
async function attachedTimeZone(
   connection: DuckDBConnection,
   alias: string,
): Promise<string> {
   const { rows } = await runSQLBounded(
      connection,
      wrapPostgres(alias, "SELECT current_setting('TimeZone') AS zone"),
   );
   return String(rows[0]?.zone ?? "");
}

/**
 * Whether Postgres received a build's read of its zone and refused it (a
 * permission, an unknown function or setting), which DuckDB words
 * `Failed to …: ERROR: …`. Any other failure, one of unknown wording
 * included, may be a lost connection: going on could build in another zone.
 */
const isRefusedRead = (error: unknown, deps: FederationDeps) =>
   /^(\w+ Error: )?Failed to [^\n]*: ERROR: /.test(errMessage(error)) &&
   deps.classifyBuildError !== undefined &&
   deps.classifyBuildError(error) !== true;

/** Whether `zone` is UTC by one of the names Postgres knows it by. */
const isUtc = (zone: string) =>
   /^(etc\/)?(utc|uct|zulu|universal|greenwich|gmt([+-]?0)?)$/i.test(zone);

/**
 * Attach again with sessions in UTC, as every session of Malloy's own Postgres
 * connection is: its SQL casts between `timestamp` and `timestamptz` in the
 * session's zone, so in `zone` a day, or a filter, would hold other rows than
 * the live query's. Asked for only where the sessions are not in UTC already,
 * since a connection pooler may refuse a session that starts with options.
 */
async function attachInUtc(
   zone: string,
   name: string,
   attach: () => Promise<string>,
): Promise<void> {
   // libpq sends PGTZ as a setting of its own, which Postgres takes over the
   // options and over the role's zone.
   const remedy = externalEnv("PGTZ")
      ? "Unset PGTZ in Publisher's environment, or set it to UTC"
      : "Set it for the connection's user: ALTER USER <user> SET timezone = 'UTC'";
   const refusal = (why: string, cause?: unknown) =>
      new Error(
         `The sessions of Postgres connection '${name}' are in the time zone ${zone || "(not reported)"}, and a build needs them in UTC, as the live query's are: ${why}. ${remedy}`,
         { cause },
      );
   let now: string;
   try {
      now = await attach();
   } catch (error) {
      // The options may hold what the environment's PGOPTIONS does.
      const said = errMessage(error).replace(
         /\boptions=('(?:\\.|[^'\\])*'|[^\s&"']*)/g,
         "options=…",
      );
      throw refusal(`opening them in UTC failed (${said.trim()})`, error);
   }
   if (!isUtc(now)) {
      throw refusal(`asked for UTC, they are in ${now || "(not reported)"}`);
   }
}

/** A SELECT as a postgres_query call: the ATTACH alias, then the SQL. */
function wrapPostgres(handle: string, innerSQL: string): string {
   const sql = `'${escapeSQL(innerSQL)}'`;
   const h = `'${escapeSQL(handle)}'`;
   // postgres_query(<attached-db alias>, <sql>).
   return `SELECT * FROM postgres_query(${h}, ${sql})`;
}

async function getSchemasForPostgres(
   connection: ApiConnection,
   malloyConnection: Connection,
): Promise<ApiSchema[]> {
   if (!connection.postgresConnection) {
      throw new Error("Postgres connection is required");
   }
   return withIntrospectionFailure(
      `schemas for Postgres connection ${connection.name}`,
      async () => {
         // Wrap in row_to_json because the Malloy Postgres driver's runSQL
         // de-JSONs each row via row.row (matching Malloy-generated queries).
         const result = await runIntrospectionSQL(
            malloyConnection,
            "SELECT row_to_json(t) as row FROM (SELECT schema_name FROM information_schema.schemata ORDER BY schema_name) t",
         );
         const rows = standardizeRunSQLResult(result);
         return rows.map((row: unknown) => {
            const typedRow = row as Record<string, unknown>;
            const schemaName = String(
               typedRow.schema_name ?? typedRow.SCHEMA_NAME ?? "",
            );
            return {
               name: schemaName,
               isHidden: [
                  "information_schema",
                  "pg_catalog",
                  "pg_toast",
               ].includes(schemaName),
               isDefault: schemaName === "public",
            };
         });
      },
   );
}

async function listTablesForPostgres(
   connection: ApiConnection,
   schemaName: string,
   malloyConnection: Connection,
   tableNames?: string[],
): Promise<ApiTable[]> {
   if (!connection.postgresConnection) {
      throw new Error("Postgres connection is required");
   }
   return withIntrospectionFailure(
      `tables for Postgres schema ${schemaName} in connection ${connection.name}`,
      async () => {
         // Wrap in row_to_json because the Malloy Postgres driver's runSQL
         // de-JSONs each row via row.row (matching Malloy-generated queries).
         const result = await runIntrospectionSQL(
            malloyConnection,
            `SELECT row_to_json(t) as row FROM (SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = ${sqlLiteralForType(schemaName, connection.type)} ${sqlInFilter("table_name", tableNames, connection.type)} ORDER BY table_name, ordinal_position) t`,
         );
         const rows = standardizeRunSQLResult(result);
         return groupColumnRowsIntoTables(rows, (t) => `${schemaName}.${t}`);
      },
   );
}
