// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The reads Publisher builds around a caller's names and tags pass the
 * bounded statement reader on every dialect, as on main: their literals keep
 * main's form, so the bounded reader's reading is unchanged.
 */

import { describe, expect, it } from "bun:test";
import { runSQLBounded } from "../../core/bounded_sql";
import { escapeSQL } from "../../duckdb/duckdb_session_setup";
import { snowflakeCostSQL, targetColumnsProbeSql } from "./warehouse_sql";

// BigQuery's probe reads its catalog with a backslash-escaped quote, which
// the bounded reader refuses for such a name, as on main.
const DIALECTS = [
   "duckdb",
   "postgres",
   "snowflake",
   "databricks",
   "trino",
   "presto",
   "mysql",
   "sqlserver",
];

const NAMES = ["customer's update log", "o'x; y", "o'x;\ny"];

/** Runs `sql` bounded against a connection that answers no rows. */
async function bounded(sql: string, dialectName?: string): Promise<unknown> {
   return runSQLBounded(
      {
         dialectName,
         runSQL: async () => ({ rows: [] }),
      } as { runSQL(): Promise<{ rows: [] }> },
      sql,
   );
}

describe("reads built around a name or a tag pass the bounded reader", () => {
   for (const dialect of DIALECTS) {
      for (const name of NAMES) {
         it(`targetColumnsProbeSql on ${dialect} for ${JSON.stringify(name)}`, async () => {
            for (const segments of [[name], ["s", name], ["c", "s", name]]) {
               const sql = targetColumnsProbeSql(dialect, segments);
               if (sql === undefined) continue;
               await expect(bounded(sql, dialect)).resolves.toBeDefined();
            }
         });
      }
   }

   for (const tag of ['{"team":"o\'update x"}', '{"t":"a\'; y"}']) {
      it(`snowflakeCostSQL for ${JSON.stringify(tag)}`, async () => {
         await expect(
            bounded(snowflakeCostSQL(tag, "db")),
         ).resolves.toBeDefined();
         await expect(
            bounded(
               `SELECT * FROM snowflake_query('${escapeSQL(snowflakeCostSQL(tag, "db"))}', 'secret')`,
            ),
         ).resolves.toBeDefined();
      });
   }
});
