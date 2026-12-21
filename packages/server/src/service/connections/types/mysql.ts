// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The `mysql` connection type's registry entry. */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { BadRequestError } from "../../../errors";
import { logger } from "../../../logger";
import {
   escapeSQL,
   installAndLoadExtension,
} from "../../duckdb/duckdb_session_setup";
import { quoteIdentifier } from "../../core/quoting";
import { federatedSourceAlias, showAliasAsConnection } from "./postgres";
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
   type ConnectionDialect,
   type CoreConnectionEntry,
   type FederatedHandle,
   type FederationConfig,
   type NamedConnection,
} from "./types";

export const MYSQL: ConnectionDialect<"mysql"> = Object.freeze({
   type: "mysql",
   attributes: attributesOf("mysql", {
      isPool: false,
      canStream: false,
   }),
   coreEntry: buildMySQLEntry,
   introspector: Object.freeze({
      schemas: getSchemasForMySQL,
      tables: listTablesForMySQL,
   }),
   passthrough: Object.freeze({
      federate: federateMySQL,
      wrap: wrapMySQL,
   }),
});

/**
 * The setup every MySQL session runs: it clears NO_BACKSLASH_ESCAPES from the
 * session's sql_mode, so a string literal reads `\` as an escape whatever the
 * server's default mode. Malloy's MySQL dialect writes literals that way, and so
 * do Publisher's own (introspection_sql.ts). The driver runs it once per
 * session, when it opens one, after its own setup (time zone,
 * group_concat_max_len, ONLY_FULL_GROUP_BY cleared). A MySQL connection's API
 * config carries no setupSQL, so this is the only one; a user setupSQL, if one
 * is ever accepted, goes after it, joined by `;\n` (the driver's separator).
 * Not hashed into the connection's digest (secret_free_digest.ts), so stored
 * tables keep their addresses.
 */
export const MYSQL_SESSION_SETUP_SQL =
   "SET SESSION sql_mode=(SELECT REPLACE(@@sql_mode,'NO_BACKSLASH_ESCAPES',''))";

function buildMySQLEntry(connection: NamedConnection): CoreConnectionEntry {
   return {
      is: "mysql",
      host: connection.mysqlConnection?.host,
      port: connection.mysqlConnection?.port,
      user: connection.mysqlConnection?.user,
      password: connection.mysqlConnection?.password,
      database: connection.mysqlConnection?.database,
      setupSQL: MYSQL_SESSION_SETUP_SQL,
   };
}

async function getSchemasForMySQL(
   connection: ApiConnection,
): Promise<ApiSchema[]> {
   if (!connection.mysqlConnection) {
      throw new Error("Mysql connection is required");
   }
   return [
      {
         name: connection.mysqlConnection.database || "mysql",
         isHidden: false,
         isDefault: true,
      },
   ];
}

async function listTablesForMySQL(
   connection: ApiConnection,
   schemaName: string,
   malloyConnection: Connection,
   tableNames?: string[],
): Promise<ApiTable[]> {
   if (!connection.mysqlConnection) {
      throw new Error("Mysql connection is required");
   }
   return withIntrospectionFailure(
      `tables for MySQL schema ${schemaName} in connection ${connection.name}`,
      async () => {
         const result = await runIntrospectionSQL(
            malloyConnection,
            `SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM information_schema.columns WHERE table_schema = ${sqlLiteralForType(schemaName, connection.type)} ${sqlInFilter("TABLE_NAME", tableNames, connection.type)} ORDER BY TABLE_NAME, ORDINAL_POSITION`,
         );
         const rows = standardizeRunSQLResult(result);
         return groupColumnRowsIntoTables(rows, (t) => `${schemaName}.${t}`);
      },
   );
}

/**
 * A MySQL source on a build session, for an extract's read: DuckDB's
 * `mysql` extension, attached READ_ONLY under a fresh alias
 * ({@link federatedSourceAlias}), its credentials in a temporary secret so
 * no attach string or error carries them. The extension's session reads
 * MySQL's `TIMESTAMP` in UTC, whatever the server's zone; `TINYINT(1)` is
 * read as the integer it holds, never as a boolean, which would read 2 as
 * true.
 */
async function federateMySQL(
   connection: DuckDBConnection,
   config: FederationConfig,
): Promise<FederatedHandle> {
   const m = config.mysqlConnection;
   if (!m?.host) {
      throw new Error(
         `MySQL connection configuration missing its host for: ${config.name}`,
      );
   }
   if (config.proxy) {
      throw new Error(
         `Connection '${config.name}' reaches MySQL through a proxy, which an extract's read cannot use`,
      );
   }
   await installAndLoadExtension(connection, "mysql");
   const alias = federatedSourceAlias();
   const secret = quoteIdentifier(`${alias}_secret`, "duckdb");
   const options = [
      "TYPE mysql",
      `HOST '${escapeSQL(m.host)}'`,
      `PORT ${Number(m.port ?? 3306)}`,
      ...(m.user !== undefined ? [`USER '${escapeSQL(m.user)}'`] : []),
      ...(m.password !== undefined
         ? [`PASSWORD '${escapeSQL(m.password)}'`]
         : []),
      ...(m.database ? [`DATABASE '${escapeSQL(m.database)}'`] : []),
   ];
   try {
      await connection.runSQL(
         `CREATE TEMPORARY SECRET ${secret} (${options.join(", ")});`,
      );
      // The read's session, pinned: TIMESTAMP in UTC whatever the server's
      // zone, TINYINT(1) as its integer, and BIT(1) as the BOOLEAN the
      // describe maps it to. DuckDB 2.0's mysql extension sets no time limit
      // of its own on a read (1.5's did, behind mysql_query_timeout_enabled);
      // the build's cancel interrupts it.
      await connection.runSQL(
         "SET mysql_session_time_zone = '+00:00'; SET mysql_tinyint1_as_boolean = false; SET mysql_bit1_as_boolean = true;",
      );
      await connection.runSQL(
         `ATTACH '' AS ${quoteIdentifier(alias, "duckdb")} (TYPE mysql, READ_ONLY, SECRET ${secret});`,
      );
      await refuseLiteralBackslashes(connection, alias);
   } catch (e) {
      throw showAliasAsConnection(e, alias, config.name);
   }
   logger.info(`Federated MySQL source '${config.name}' for passthrough`);
   return { handle: alias, sourceType: "mysql", privateAlias: alias };
}

/**
 * Throws when a session the extension opens on `alias` reads `\\` in a
 * string literal as itself (`NO_BACKSLASH_ESCAPES`), as Malloy's SQL, which
 * escapes with it, does not: the extension sets no `sql_mode` of its own,
 * so its sessions take the server's global one, and a literal in the read
 * could match other rows, or none. Asked before the read, so a read that
 * returns no rows is refused too (the read's own check confirms the session
 * that ran it: run/mysql_origin_read.ts).
 */
async function refuseLiteralBackslashes(
   connection: DuckDBConnection,
   alias: string,
): Promise<void> {
   const probe = await connection.runSQL(
      wrapMySQL(alias, "SELECT @@SESSION.sql_mode AS sql_mode"),
      { rowLimit: 1 },
   );
   const mode = String(
      (probe.rows[0] as Record<string, unknown> | undefined)?.sql_mode ?? "",
   );
   if (/\bNO_BACKSLASH_ESCAPES\b/i.test(mode)) {
      // A property of the server's configuration: a retry fails the same.
      throw new BadRequestError(
         `MySQL reads \\ in a string literal as itself on ${alias} (sql_mode NO_BACKSLASH_ESCAPES), where an extract's SQL escapes with it: clear NO_BACKSLASH_ESCAPES from the server's global sql_mode`,
      );
   }
}

/** A SELECT as a mysql_query call: the ATTACH alias, then the SQL. */
function wrapMySQL(handle: string, innerSQL: string): string {
   return `SELECT * FROM mysql_query('${escapeSQL(handle)}', '${escapeSQL(innerSQL)}')`;
}
