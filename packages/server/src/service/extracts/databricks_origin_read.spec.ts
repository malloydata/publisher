// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Databricks build read: the exact-text SQL it runs, the session it
 * opens (set up as Malloy's live session, checked to be in UTC), and the
 * paging and closing of its stream, against a driver that answers as
 * `@databricks/sql` does.
 */

import { describe, expect, it } from "bun:test";
import {
   type DatabricksConnect,
   type DatabricksOperation,
   databricksExactSelect,
   databricksSessionStatements,
   streamDatabricksRows,
} from "./databricks_origin_read";

describe("the Databricks exact read", () => {
   it("writes every value the driver hands over inexactly as its text, under its own name", () => {
      expect(
         databricksExactSelect("SELECT * FROM main.s.t -- note", [
            { name: "id", originType: "int" },
            { name: "big", originType: "bigint" },
            { name: "amount", originType: "decimal(38,10)" },
            { name: "ratio", originType: "double" },
            { name: "f", originType: "float" },
            { name: "day", originType: "date" },
            { name: "at", originType: "timestamp" },
            { name: "wall", originType: "timestamp_ntz" },
            { name: "name", originType: "string collate UTF8_LCASE" },
            { name: "ok", originType: "boolean" },
         ]),
      ).toBe(
         [
            "SELECT __o.`id`, CAST(__o.`big` AS STRING) AS `big`, CAST(__o.`amount` AS STRING) AS `amount`, CAST(__o.`ratio` AS STRING) AS `ratio`, CAST(__o.`f` AS STRING) AS `f`, CAST(__o.`day` AS STRING) AS `day`, date_format(__o.`at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `at`, date_format(__o.`wall`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `wall`, __o.`name`, __o.`ok` FROM (",
            "SELECT * FROM main.s.t -- note",
            ") AS __o",
         ].join("\n"),
      );
   });

   it("reaches into arrays and structs, keeping a NULL struct NULL, and leaves exact ones alone", () => {
      expect(
         databricksExactSelect("SELECT 1", [
            { name: "tags", originType: "array<string>" },
            { name: "amounts", originType: "array<array<decimal(9,2)>>" },
            {
               name: "o",
               originType: "struct<id:int,`it's`:bigint,at:timestamp>",
            },
            { name: "plain", originType: "struct<a:int,b:string>" },
         ]),
      ).toBe(
         [
            "SELECT __o.`tags`, transform(__o.`amounts`, __x0 -> transform(__x0, __x1 -> CAST(__x1 AS STRING))) AS `amounts`, CASE WHEN __o.`o` IS NULL THEN NULL ELSE named_struct('id', __o.`o`.`id`, 'it\\'s', CAST(__o.`o`.`it's` AS STRING), 'at', date_format(__o.`o`.`at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS')) END AS `o`, __o.`plain` FROM (",
            "SELECT 1",
            ") AS __o",
         ].join("\n"),
      );
   });
});

describe("the Databricks build session", () => {
   const config = {
      host: "adb-1.net",
      path: "/sql/1.0/warehouses/w",
      token: "t",
      defaultCatalog: "main",
      defaultSchema: "sales",
      setupSQL: "SET ansi_mode = true;\nSET spark.sql.shuffle.partitions = 8",
   };

   it("is set up as Malloy's live session is, in its order", () => {
      expect(databricksSessionStatements(config)).toEqual([
         "SET TIME ZONE 'UTC'",
         "USE CATALOG main",
         "USE SCHEMA sales",
         "SET ansi_mode = true",
         "SET spark.sql.shuffle.partitions = 8",
      ]);
      expect(databricksSessionStatements({ host: "h" })).toEqual([
         "SET TIME ZONE 'UTC'",
      ]);
   });

   /** A driver that records each statement and pages `rows` two at a time. */
   function driver(
      rows: object[],
      options: { tz?: string; failAt?: string } = {},
   ) {
      const log: string[] = [];
      let open = 0;
      const connect: DatabricksConnect = async () => {
         open++;
         return {
            session: {
               async executeStatement(sql: string) {
                  log.push(sql);
                  if (sql === options.failAt) throw new Error("refused");
                  open++;
                  let at = 0;
                  const op: DatabricksOperation = {
                     async fetchAll() {
                        return sql.startsWith("SELECT current_timezone()")
                           ? [{ tz: options.tz ?? "UTC" }]
                           : [];
                     },
                     async fetchChunk({ maxRows }) {
                        const page = rows.slice(at, at + Math.min(maxRows, 2));
                        at += page.length;
                        return page;
                     },
                     async hasMoreRows() {
                        return at < rows.length;
                     },
                     async cancel() {
                        log.push("cancel");
                     },
                     async close() {
                        open--;
                     },
                  };
                  return op;
               },
               async close() {
                  log.push("session closed");
               },
            },
            async close() {
               open--;
               log.push("client closed");
            },
         };
      };
      return { connect, log, open: () => open };
   }

   const drain = async (it: AsyncIterable<Record<string, unknown>>) => {
      const out: Record<string, unknown>[] = [];
      for await (const r of it) out.push(r);
      return out;
   };

   it("pins UTC, checks it, then pages the rows, closing everything after", async () => {
      const rows = [{ a: 1 }, { a: 2 }, { a: 3 }];
      const d = driver(rows);
      expect(
         await drain(
            streamDatabricksRows(config, "SELECT a", undefined, d.connect),
         ),
      ).toEqual(rows);
      expect(d.log).toEqual([
         "SET TIME ZONE 'UTC'",
         "USE CATALOG main",
         "USE SCHEMA sales",
         "SET ansi_mode = true",
         "SET spark.sql.shuffle.partitions = 8",
         "SELECT current_timezone() AS tz",
         "SELECT a",
         "session closed",
         "client closed",
      ]);
      expect(d.open()).toBe(0);
   });

   it("refuses a session its setupSQL moved off UTC, before reading a row", async () => {
      const d = driver([{ a: 1 }], { tz: "America/New_York" });
      await expect(
         drain(streamDatabricksRows(config, "SELECT a", undefined, d.connect)),
      ).rejects.toThrow(
         "the build's Databricks session is in the time zone America/New_York, not UTC",
      );
      expect(d.log).not.toContain("SELECT a");
      expect(d.open()).toBe(0);
   });

   it("closes everything when a statement fails", async () => {
      const d = driver([{ a: 1 }], { failAt: "USE SCHEMA sales" });
      await expect(
         drain(streamDatabricksRows(config, "SELECT a", undefined, d.connect)),
      ).rejects.toThrow("refused");
      expect(d.log.slice(-2)).toEqual(["session closed", "client closed"]);
      expect(d.open()).toBe(0);
   });

   it("cancels the statement on abort, and closes everything", async () => {
      const d = driver([{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }]);
      const abort = new AbortController();
      const seen: unknown[] = [];
      await expect(
         (async () => {
            for await (const r of streamDatabricksRows(
               config,
               "SELECT a",
               abort.signal,
               d.connect,
            )) {
               seen.push(r);
               abort.abort();
            }
         })(),
      ).rejects.toThrow("the build was cancelled");
      expect(d.log).toContain("cancel");
      expect(seen.length).toBeLessThan(4);
      expect(d.open()).toBe(0);
   });
});
