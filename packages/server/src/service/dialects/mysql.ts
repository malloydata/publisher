// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The `mysql` connection type's registry entry. */

import type { Connection } from "@malloydata/malloy";
import { standardizeRunSQLResult } from "../gcs_s3_utils";
import { runIntrospectionSQL, sqlLiteralForType } from "../introspection_sql";
import {
   groupColumnRowsIntoTables,
   sqlInFilter,
   withIntrospectionFailure,
} from "../introspection_helpers";
import type {
   ApiConnection,
   ApiSchema,
   ApiTable,
   ConnectionDialect,
   CoreConnectionEntry,
   NamedConnection,
} from "./types";

export const MYSQL: ConnectionDialect = Object.freeze({
   type: "mysql",
   attributes: Object.freeze({
      dialectName: "mysql",
      isPool: false,
      canPersist: true,
      canStream: false,
   }),
   coreEntry: buildMySQLEntry,
   introspector: Object.freeze({
      schemas: getSchemasForMySQL,
      tables: listTablesForMySQL,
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
