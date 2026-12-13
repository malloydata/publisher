// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each dialect's SQL row, keyed by Malloy's `dialectName` like the
 * capability table: the record is total over `DialectName`, so a new
 * dialect does not compile until it has a row. A dialect no row names gets
 * {@link UNREGISTERED_SQL}.
 */

import {
   type DialectName,
   registeredDialect,
} from "../../materialization/domain/dialect";
import { BIGQUERY_SQL } from "./bigquery";
import { DATABRICKS_SQL } from "./databricks";
import { DUCKDB_SQL } from "./duckdb";
import { MYSQL_SQL } from "./mysql";
import { type DialectSql, UNREGISTERED_SQL } from "./port";
import { POSTGRES_SQL } from "./postgres";
import { SNOWFLAKE_SQL } from "./snowflake";
import { SQLSERVER_SQL } from "./sqlserver";
import { PRESTO_SQL, TRINO_SQL } from "./trino";

const DIALECT_SQL: Readonly<Record<DialectName, DialectSql>> = Object.freeze({
   duckdb: DUCKDB_SQL,
   postgres: POSTGRES_SQL,
   standardsql: BIGQUERY_SQL,
   snowflake: SNOWFLAKE_SQL,
   databricks: DATABRICKS_SQL,
   trino: TRINO_SQL,
   presto: PRESTO_SQL,
   mysql: MYSQL_SQL,
   sqlserver: SQLSERVER_SQL,
});

/** `dialect`'s SQL row, or the unregistered row for one the table does not name. */
export function sqlOf(dialect: unknown): DialectSql {
   const name = registeredDialect(dialect);
   return name === undefined ? UNREGISTERED_SQL : DIALECT_SQL[name];
}
