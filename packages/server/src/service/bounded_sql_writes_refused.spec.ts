// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   boundedRows,
   NotABoundedReadError,
   runSQLBounded,
} from "./bounded_sql";

/**
 * A statement that opens like a read but writes: a data-modifying CTE or
 * `SELECT … INTO`. `runSQLBounded` refuses it before it is sent.
 */
describe("runSQLBounded refuses a read-shaped statement that writes", () => {
   const sent: string[] = [];
   const connection = {
      runSQL: async (sql: string) => {
         sent.push(sql);
         return { rows: [] };
      },
   };

   for (const sql of [
      "WITH gone AS (DELETE FROM t WHERE id = 1 RETURNING *) SELECT * FROM gone",
      "WITH x AS (UPDATE t SET a = 1 RETURNING a) SELECT a FROM x",
      "WITH x AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM x",
      "with x as (merge into t using s on t.id = s.id when matched then delete) select 1",
      "SELECT * INTO new_t FROM t",
      "select a\ninto\ttemp_copy from t",
      "(SELECT 1 INTO x)",
      "/* note */ WITH a AS (SELECT 1) SELECT * INTO b FROM a",
      // MySQL reads `\'` as an escaped quote, so this INTO is outside the string.
      "SELECT 'a\\'' INTO OUTFILE '/tmp/x' -- '",
      "SELECT 'a\\'';\nDELETE FROM t -- '",
      // Postgres and Snowflake read $$ … $$ as a string, so this INTO is outside it.
      "SELECT $$'$$ INTO x -- '",
      "SELECT $q$'$q$ INTO x -- '",
      // MySQL reads # as a comment, so this quote is in it and INTO is not.
      "SELECT 1 # '\nINTO OUTFILE '/tmp/x' -- '",
   ]) {
      it(sql.replace(/\s+/g, " "), async () => {
         await expect(runSQLBounded(connection, sql)).rejects.toBeInstanceOf(
            NotABoundedReadError,
         );
         expect(sent).toEqual([]);
      });
   }

   it("but reads a statement that only names such a word in a string, an identifier or a comment", async () => {
      for (const sql of [
         "SELECT 'DELETE' AS verb, \"into\" FROM t",
         "WITH a AS (SELECT 1) SELECT * FROM a -- then INSERT INTO b",
         "SELECT path FROM ducklake_delete_file /* UPDATE later */",
         "SELECT `update` FROM t",
         // A function, not the statement keyword: MySQL's INSERT(), Snowflake's TRUNCATE().
         "SELECT INSERT(name, 1, 2, 'x') AS n, TRUNCATE (amount, 2) AS a FROM t",
         "SELECT 'a\\\\' AS backslash FROM t",
         // A dollar quote or a # that hides nothing, and a positional parameter.
         "SELECT $$it's$$ AS q, a # b AS x FROM t WHERE id = $1",
      ]) {
         expect(await boundedRows(connection, sql)).toEqual([]);
      }
   });
});
