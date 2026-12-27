// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Databricks build session: the session it opens (set up as Malloy's
 * live session, checked to be in UTC), and the paging and closing of its
 * stream, against a driver that answers as `@databricks/sql` does.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { recordConnectionType } from "../../connections/connection_type";
import {
   type DatabricksConnect,
   type DatabricksOperation,
   databricksRowStream,
   databricksSessionStatements,
   streamDatabricksRows,
} from "./databricks_build_session";
import { StagedOriginRefusedError } from "./staged_origin_refusal";
import {
   ORIGIN_STREAMS,
   StagedReadShortError,
   stageOriginRead,
   stagingDirectory,
} from "./staged_origin_read";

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
      // A refusal, never retryable: every attempt meets the same setupSQL.
      await expect(
         drain(streamDatabricksRows(config, "SELECT a", undefined, d.connect)),
      ).rejects.toBeInstanceOf(StagedOriginRefusedError);
      expect(d.log).not.toContain("SELECT a");
      expect(d.open()).toBe(0);
   });

   it("cancels a setup statement the abort finds running", async () => {
      const abort = new AbortController();
      const log: string[] = [];
      const connect: DatabricksConnect = async () => ({
         session: {
            async executeStatement(sql: string) {
               log.push(sql);
               let fail: (e: Error) => void = () => undefined;
               const pending = new Promise<object[]>((_, reject) => {
                  fail = reject;
               });
               return {
                  // The setup statement is still running when the build
                  // is cancelled.
                  fetchAll: () => {
                     if (sql !== "USE SCHEMA sales") return Promise.resolve([]);
                     queueMicrotask(() => abort.abort());
                     return pending;
                  },
                  fetchChunk: async () => [],
                  hasMoreRows: async () => false,
                  async cancel() {
                     log.push(`cancel ${sql}`);
                     fail(new Error("cancelled"));
                  },
                  async close() {
                     log.push(`close ${sql}`);
                  },
               };
            },
            close: async () => undefined,
         },
         close: async () => undefined,
      });
      await expect(
         drain(streamDatabricksRows(config, "SELECT a", abort.signal, connect)),
      ).rejects.toThrow("cancelled");
      expect(log).toContain("cancel USE SCHEMA sales");
      expect(log).not.toContain("SELECT a");
   });

   it("cancels a statement whose handle arrives after the abort", async () => {
      const abort = new AbortController();
      const log: string[] = [];
      const connect: DatabricksConnect = async () => ({
         session: {
            async executeStatement(sql: string) {
               log.push(sql);
               // The build is cancelled while the statement is submitted.
               if (sql === "USE CATALOG main") abort.abort();
               return {
                  fetchAll: async () => {
                     log.push(`fetch ${sql}`);
                     return [];
                  },
                  fetchChunk: async () => [],
                  hasMoreRows: async () => false,
                  async cancel() {
                     log.push(`cancel ${sql}`);
                  },
                  async close() {
                     log.push(`close ${sql}`);
                  },
               };
            },
            close: async () => undefined,
         },
         close: async () => undefined,
      });
      await expect(
         drain(streamDatabricksRows(config, "SELECT a", abort.signal, connect)),
      ).rejects.toThrow("the build was cancelled");
      expect(log.slice(-3)).toEqual([
         "USE CATALOG main",
         "cancel USE CATALOG main",
         "close USE CATALOG main",
      ]);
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

describe("the staged read of a Databricks origin", () => {
   it("streams through the registered build session, never the connection", async () => {
      // Malloy's Databricks connection has no runSQLStream: without the
      // registered streamer the read would be refused as unstreamable.
      const connection = recordConnectionType(
         { name: "dbx", dialectName: "databricks" } as unknown as Connection,
         "databricks",
      );
      expect(ORIGIN_STREAMS.get("databricks")).toBe(databricksRowStream);
      const dir = await stagingDirectory();
      try {
         await expect(
            stageOriginRead(
               { connection },
               "SELECT 1 AS a",
               [{ name: "a", type: "INTEGER" }],
               dir.dir,
            ),
         ).rejects.toThrow(
            "dbx has no Databricks configuration to open a build session from",
         );
      } finally {
         await dir.remove();
      }
   });

   it("is counted, so a transfer cut short fails the build", async () => {
      // apache-arrow 13 reads a payload cut at an IPC message boundary as a
      // clean end, and the driver checks no declared row count: only the
      // read's own total catches it.
      const registered = ORIGIN_STREAMS.get("databricks")!;
      const connection = recordConnectionType(
         { name: "dbx", dialectName: "databricks" } as unknown as Connection,
         "databricks",
      );
      const sent: string[] = [];
      // The registered streamer's flags, over a driver that loses a row.
      const cut = Object.assign(
         (_c: Connection, sql: string) => {
            sent.push(sql);
            return (async function* () {
               yield { a: 1, __publisher_total: 2 };
            })();
         },
         { endsExplicitly: registered.endsExplicitly },
      );
      const dir = await stagingDirectory();
      try {
         await expect(
            stageOriginRead(
               { connection },
               "SELECT a FROM t",
               [{ name: "a", type: "INTEGER" }],
               dir.dir,
               { streams: new Map([["databricks", cut]]) },
            ),
         ).rejects.toBeInstanceOf(StagedReadShortError);
         expect(sent[0]).toContain("COUNT(*) OVER () AS __publisher_total");
      } finally {
         await dir.remove();
      }
   });
});
