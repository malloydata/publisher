// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// R-13: a load's read of its upstream tables' native column types. A table
// read once keeps its reading until an explicit refresh; a failed read keeps
// the last reading, so a transient failure never moves an address; a table
// never read reads what failed (`catalog_query_failed`, …), stable until a read succeeds.

import { openTempDuckDB } from "../../../test_helpers/temp_storage";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError } from "../../../errors";
import { logger } from "../../../logger";
import { upstreamTableKey } from "../domain/upstream_schemas";
import {
   type DescribeUnlisted,
   readUpstreamSchemas,
} from "./upstream_schema_read";

const temp = openTempDuckDB("upstream-read-", "duckdb", {
   file: "duckdb.db",
   workingDirectory: true,
});
const duckdb = temp.connection;

beforeAll(async () => {
   await duckdb.runSQL(
      "CREATE TABLE t_dec AS SELECT CAST(1.5 AS DECIMAL(10,2)) AS amt, 'a' AS cat",
   );
   await duckdb.runSQL("CREATE TABLE t_flaky AS SELECT 1 AS n");
   await duckdb.runSQL("CREATE TABLE t_cold AS SELECT 1 AS n");
});

afterAll(async () => {
   await temp.dispose();
});

const key = (table: string) =>
   upstreamTableKey({ connectionName: "duckdb", table });

/** `duckdb`, whose catalog reads fail while `failing.on`. */
function flaky(failing: { on: boolean }): Connection {
   return new Proxy(duckdb, {
      get(target, prop, receiver) {
         if (prop === "runSQL") {
            return (...args: Parameters<Connection["runSQL"]>) =>
               failing.on
                  ? Promise.reject(new Error("catalog unavailable"))
                  : target.runSQL(...args);
         }
         const value = Reflect.get(target, prop, receiver);
         return typeof value === "function" ? value.bind(target) : value;
      },
   });
}

const read = (
   tables: string[],
   connection: Connection,
   refresh: boolean,
   extractBound?: boolean,
) =>
   readUpstreamSchemas({
      tables: tables.map((table) => ({ connectionName: "duckdb", table })),
      connection: async () => connection,
      refresh,
      timeoutMs: 5_000,
      ...(extractBound !== undefined
         ? { extractBound: async () => (extractBound ? {} : undefined) }
         : {}),
   });

describe("R-13: reading the upstream tables' column types", () => {
   it("warns, masked, when whether a connection is extract-bound cannot be read, and reads it as not bound", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const readings = await readUpstreamSchemas({
            tables: [{ connectionName: "duckdb", table: "t_dec" }],
            connection: async () => duckdb,
            refresh: true,
            timeoutMs: 5_000,
            extractBound: async () => {
               throw Object.assign(
                  new Error(
                     "registry read failed for postgres://admin:hunter2-bound-secret@db:5432/x",
                  ),
                  { code: "E_BOUND" },
               );
            },
         });
         expect(readings[key("t_dec")]).not.toHaveProperty("unread");
         const lines = (
            warn.mock.calls as unknown as [string, Record<string, unknown>][]
         ).filter(([message]) =>
            message.startsWith(
               "Could not read whether a connection is extract-bound",
            ),
         );
         expect(lines).toHaveLength(1);
         expect(lines[0][1]).toMatchObject({
            connectionName: "duckdb",
            code: "E_BOUND",
         });
         expect(String(lines[0][1].message)).toContain("registry read failed");
         expect(String(lines[0][1].message)).not.toContain(
            "hunter2-bound-secret",
         );
      } finally {
         warn.mockRestore();
      }
   });

   it("never reads an extract's address on an extract-bound connection, which no build writes, whatever the catalog holds", async () => {
      // A table of that name exists here: it is still not read, so a source
      // over it is refused upstream_unread rather than folded as read.
      await duckdb.runSQL(
         "CREATE TABLE IF NOT EXISTS orders__x0123456789abcdef AS SELECT 1 AS n",
      );
      expect(
         (await read(["orders__x0123456789abcdef"], duckdb, true, true))[
            key("orders__x0123456789abcdef")
         ],
      ).toEqual({
         unread: "not_read",
         detail: "an extract's address, which no build writes",
      });
   });

   it("reads an ordinary table whose name looks like an extract's address, on a connection with no extracts", async () => {
      await duckdb.runSQL(
         "CREATE TABLE IF NOT EXISTS orders__x0123456789abcdef AS SELECT 1 AS n",
      );
      for (const extractBound of [false, undefined]) {
         const reading = (
            await read(
               ["orders__x0123456789abcdef"],
               duckdb,
               true,
               extractBound,
            )
         )[key("orders__x0123456789abcdef")];
         expect(reading).not.toHaveProperty("unread");
      }
   });

   it("reads a table that an extract-bound view names at its storage destination's name under the managed connection's own", async () => {
      const lake = new DuckDBConnection("lake", ":memory:");
      await lake.runSQL("ATTACH ':memory:' AS \"my lake\"");
      await lake.runSQL(
         'CREATE TABLE "my lake".main.t AS SELECT 1::DECIMAL(10,2) AS amt',
      );
      const table = { connectionName: "my lake", table: "Store.main.t" };
      const readAs = async (movesBack: boolean, catalog?: string) =>
         Object.values(
            await readUpstreamSchemas({
               tables: [table],
               connection: async () => lake,
               refresh: true,
               timeoutMs: 5_000,
               extractBound: async () => (catalog ? { catalog } : {}),
               movesBack,
            }),
         );
      try {
         expect(await readAs(true, "store")).toEqual([
            {
               columns: [{ name: "amt", nativeType: "DECIMAL(10,2)" }],
               dialect: "duckdb",
            },
         ]);
         // Another catalog's table is not this one; nor is any moved back for
         // a version that keeps what 0.30.x read.
         for (const read of [
            await readAs(true, "other"),
            await readAs(true),
            await readAs(false, "store"),
         ]) {
            expect(read).toEqual([
               expect.objectContaining({ unread: "not_found" }),
            ]);
         }
      } finally {
         await lake.close();
      }
   });

   it("reads each column's native type, precision and scale included", async () => {
      const readings = await read(["t_dec"], duckdb, true);
      expect(readings[key("t_dec")]).toEqual({
         columns: [
            { name: "amt", nativeType: "DECIMAL(10,2)" },
            { name: "cat", nativeType: "VARCHAR" },
         ],
         dialect: "duckdb",
      });
   });

   it("keeps a table's reading until a refresh reads it again", async () => {
      await read(["t_dec"], duckdb, true);
      await duckdb.runSQL("ALTER TABLE t_dec ALTER amt TYPE DECIMAL(12,4)");
      expect(
         (await read(["t_dec"], duckdb, false))[key("t_dec")],
      ).toMatchObject({
         columns: [{ name: "amt", nativeType: "DECIMAL(10,2)" }, {}],
      });
      expect((await read(["t_dec"], duckdb, true))[key("t_dec")]).toMatchObject(
         {
            columns: [{ name: "amt", nativeType: "DECIMAL(12,4)" }, {}],
         },
      );
   });

   it("keeps the last reading when a refresh's read fails, so the address does not move", async () => {
      const failing = { on: false };
      const connection = flaky(failing);
      const first = await read(["t_flaky"], connection, true);
      failing.on = true;
      const during = await read(["t_flaky"], connection, true);
      const last = {
         columns: [{ name: "n", nativeType: "INTEGER" }],
         dialect: "duckdb",
      };
      expect(first[key("t_flaky")]).toEqual(last);
      // Marked: a version's contract keeps no earlier reading.
      expect(during[key("t_flaky")]).toEqual({ ...last, standIn: true });
      failing.on = false;
      expect(
         (await read(["t_flaky"], connection, false))[key("t_flaky")],
      ).toEqual({ ...last, standIn: true });
      expect(
         (await read(["t_flaky"], connection, true))[key("t_flaky")],
      ).toEqual(last);
   });

   it("reads a failed read as failed (`catalog_query_failed`), never its last reading, for a caller that asks", async () => {
      const failing = { on: false };
      const connection = flaky(failing);
      await read(["t_flaky"], connection, true);
      failing.on = true;
      const during = await readUpstreamSchemas({
         tables: [{ connectionName: "duckdb", table: "t_flaky" }],
         connection: async () => connection,
         refresh: true,
         timeoutMs: 5_000,
         keepLastOnFailure: false,
      });
      expect(during[key("t_flaky")]).toMatchObject({
         unread: "catalog_query_failed",
      });
      // The last reading is still there for a caller that keeps it.
      expect(
         (await read(["t_flaky"], connection, true))[key("t_flaky")],
      ).toEqual({
         columns: [{ name: "n", nativeType: "INTEGER" }],
         dialect: "duckdb",
         standIn: true,
      });
   });

   it("reads a table never read as failed while its read fails, then its columns", async () => {
      const failing = { on: true };
      const connection = flaky(failing);
      expect(
         (await read(["t_cold"], connection, false))[key("t_cold")],
      ).toMatchObject({ unread: "catalog_query_failed" });
      // Not kept: the next load tries again.
      failing.on = false;
      expect(
         (await read(["t_cold"], connection, false))[key("t_cold")],
      ).toEqual({
         columns: [{ name: "n", nativeType: "INTEGER" }],
         dialect: "duckdb",
      });
   });

   it("retries a failed read within the load, so a passing failure reads the table", async () => {
      await duckdb.runSQL("CREATE TABLE t_retry AS SELECT 1 AS n");
      let failures = 1;
      const connection = new Proxy(duckdb, {
         get(target, prop, receiver) {
            if (prop === "runSQL") {
               return (...args: Parameters<Connection["runSQL"]>) =>
                  failures-- > 0
                     ? Promise.reject(new Error("catalog unavailable"))
                     : target.runSQL(...args);
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
         },
      });
      expect(
         (await read(["t_retry"], connection, true))[key("t_retry")],
      ).toEqual({
         columns: [{ name: "n", nativeType: "INTEGER" }],
         dialect: "duckdb",
      });
   });

   it("reads a file as Malloy reads its schema", async () => {
      fs.writeFileSync(path.join(temp.dir, "f.csv"), "cat,amt\na,1.5\n");
      const file = path.join(temp.dir, "f.csv");
      const readings = await read([`'${file}'`], duckdb, true);
      expect(readings[key(`'${file}'`)]).toEqual({
         columns: [
            { name: "cat", nativeType: "VARCHAR" },
            { name: "amt", nativeType: "DOUBLE" },
         ],
         dialect: "duckdb",
      });
   });

   it("reads a table whose connection does not resolve as `connection_failed`", async () => {
      const readings = await readUpstreamSchemas({
         tables: [{ connectionName: "gone", table: "t" }],
         connection: async () => {
            throw new Error("no such connection");
         },
         refresh: true,
      });
      expect(
         readings[upstreamTableKey({ connectionName: "gone", table: "t" })],
      ).toMatchObject({ unread: "connection_failed" });
   });

   it("F-61: keeps a failed connection's error, its credentials and storage URLs redacted", async () => {
      const readings = await readUpstreamSchemas({
         tables: [{ connectionName: "gone", table: "t" }],
         connection: async () => {
            throw new Error(
               "postgres://admin:hunter2pg@h/db refused; password=hunter2kw; https://bucket.example.com/x?token=tokzzz",
            );
         },
         refresh: true,
      });
      const reading = readings[
         upstreamTableKey({ connectionName: "gone", table: "t" })
      ] as { detail?: string };
      expect(reading.detail).toContain("refused");
      for (const leak of [
         "hunter2pg",
         "hunter2kw",
         "tokzzz",
         "bucket.example",
      ]) {
         expect(reading.detail).not.toContain(leak);
      }
   });
});

describe("R-13: an upstream table's path, resolved as the warehouse resolves SQL", () => {
   /** The catalog SQL a read of `table` on `dialect` sends. */
   async function catalogSQL(dialect: string, table: string): Promise<string> {
      const sent: string[] = [];
      const connection = {
         dialectName: dialect,
         runSQL: async (sql: string) => {
            sent.push(sql);
            return { rows: [], totalRows: 0 };
         },
      } as unknown as Connection;
      // Each call a new connection object, so no reading is kept.
      await readUpstreamSchemas({
         tables: [{ connectionName: "w", table }],
         connection: async () => connection,
         refresh: true,
         timeoutMs: 5_000,
      });
      expect(sent.length).toBe(1);
      return sent[0];
   }

   it("lower-cases an unquoted Postgres part and keeps a quoted one", async () => {
      expect(await catalogSQL("postgres", "Public.Orders")).toContain(
         `to_regclass('"public"."orders"')`,
      );
      expect(await catalogSQL("postgres", 'public."Orders"')).toContain(
         `to_regclass('"public"."Orders"')`,
      );
   });

   it("upper-cases an unquoted Snowflake part and keeps a quoted one", async () => {
      const unquoted = await catalogSQL("snowflake", "analytics.Sales.orders");
      expect(unquoted).toContain(`"ANALYTICS".information_schema.columns`);
      expect(unquoted).toContain("'SALES'");
      expect(unquoted).toContain("'ORDERS'");
      const quoted = await catalogSQL(
         "snowflake",
         '"analytics"."Sales"."orders"',
      );
      expect(quoted).toContain(`"analytics".information_schema.columns`);
      expect(quoted).toContain("'Sales'");
      expect(quoted).toContain("'orders'");
   });

   it("reads a BigQuery path as written", async () => {
      const sql = await catalogSQL("standardsql", "Proj.Sales.Orders");
      expect(sql).toContain("`Proj`.`Sales`.INFORMATION_SCHEMA.COLUMNS");
      expect(sql).toContain("'Orders'");
   });
});

describe("R-13: what the catalog holds, read as a stable reading", () => {
   /** One table read on a fake `dialect` connection answering `rows`, or failing. */
   async function readingOf(
      dialect: string,
      table: string,
      rows: Record<string, unknown>[] | Error,
   ) {
      let calls = 0;
      const connection = {
         dialectName: dialect,
         runSQL: async () => {
            calls++;
            if (rows instanceof Error) throw rows;
            return { rows, totalRows: rows.length };
         },
      } as unknown as Connection;
      const readings = await readUpstreamSchemas({
         tables: [{ connectionName: "w", table }],
         connection: async () => connection,
         refresh: true,
         timeoutMs: 5_000,
      });
      return {
         reading: readings[upstreamTableKey({ connectionName: "w", table })],
         calls,
      };
   }

   it("reads a BigQuery wildcard table the catalog has no columns for as not_found, read once", async () => {
      const { reading, calls } = await readingOf(
         "standardsql",
         "proj.ds.events_*",
         [],
      );
      expect(reading).toEqual({ unread: "not_found" });
      expect(calls).toBe(1);
   });

   it("takes from the caller's describe a table that no catalog lists", async () => {
      const read = async (
         said: Awaited<NonNullable<ReturnType<DescribeUnlisted>>>,
      ) => {
         const connection = {
            dialectName: "standardsql",
            runSQL: async () => ({ rows: [], totalRows: 0 }),
         } as unknown as Connection;
         const readings = await readUpstreamSchemas({
            tables: ["w_*", "t"].map((table) => ({
               connectionName: "w",
               table: `p.d.${table}`,
            })),
            connection: async () => connection,
            refresh: true,
            timeoutMs: 500,
            describeUnlisted: (_connection, table) =>
               table.endsWith("*") ? Promise.resolve(said) : undefined,
         });
         return ["w_*", "t"].map(
            (table) =>
               readings[
                  upstreamTableKey({
                     connectionName: "w",
                     table: `p.d.${table}`,
                  })
               ],
         );
      };
      const listed = { unread: "not_found" } as const;
      const columns = [{ name: "id", nativeType: "INT64" }];
      expect(await read({ columns })).toEqual([
         { columns, dialect: "standardsql" },
         listed,
      ]);
      expect(await read({ unsupported: true })).toEqual([
         { unread: "unparseable" },
         listed,
      ]);
      expect(
         await read({
            failed: "Not found: Table p:d.w_*",
         }),
      ).toEqual([listed, listed]);
      const [failed] = await read({ failed: "socket hang up" });
      expect(failed).toMatchObject({ unread: "catalog_query_failed" });
   });

   it("reads an unqualified Snowflake name held in two schemas as ambiguous", async () => {
      const row = (schema: string) => ({
         table_catalog: "DB",
         table_schema: schema,
         table_name: "ORDERS",
         column_name: "ID",
         data_type: "NUMBER",
      });
      const { reading } = await readingOf("snowflake", "orders", [
         row("A"),
         row("B"),
      ]);
      expect(reading).toEqual({ unread: "ambiguous" });
   });

   it("still reads a failed catalog query as catalog_query_failed, after retrying", async () => {
      const { reading, calls } = await readingOf(
         "standardsql",
         "proj.ds.events",
         new Error("catalog unavailable"),
      );
      expect(reading).toMatchObject({ unread: "catalog_query_failed" });
      expect(calls).toBeGreaterThan(1);
   });

   // An extract-bound connection's statement gate admits one SELECT, so it
   // refuses a DESCRIBE or a catalog read with a BadRequestError. That is the
   // same answer every time: read once, never retried, its reason unchanged.
   const gateRefusal = () =>
      new BadRequestError(
         "A statement on 'w' reads main.t, which it may not: SQL on 'w' reads one SELECT over tables named in full",
      );
   /** A failure a retry may clear: the database dropped the connection. */
   const transientFailure = () =>
      Object.assign(new Error("connection reset"), { code: "ECONNRESET" });

   it("reads a catalog query the connection's gate refuses as catalog_query_failed, read once", async () => {
      const { reading, calls } = await readingOf(
         "standardsql",
         "proj.ds.events",
         gateRefusal(),
      );
      expect(reading).toMatchObject({ unread: "catalog_query_failed" });
      expect(calls).toBe(1);
   });

   it("reads a DuckDB describe the connection's gate refuses as catalog_query_failed, read once", async () => {
      const { reading, calls } = await readingOf("duckdb", "t", gateRefusal());
      expect(reading).toMatchObject({ unread: "catalog_query_failed" });
      expect(calls).toBe(1);
   });

   it("still retries a transient failure, a catalog query's and a describe's", async () => {
      for (const dialect of ["standardsql", "duckdb"]) {
         const { reading, calls } = await readingOf(
            dialect,
            dialect === "duckdb" ? "t" : "proj.ds.events",
            transientFailure(),
         );
         expect(reading).toMatchObject({ unread: "catalog_query_failed" });
         expect(calls).toBeGreaterThan(1);
      }
   });

   it("still retries a bad-request error that wraps a transient failure", async () => {
      const wrapped = new BadRequestError("the read failed", {
         cause: transientFailure(),
      });
      const { calls } = await readingOf(
         "standardsql",
         "proj.ds.events",
         wrapped,
      );
      expect(calls).toBeGreaterThan(1);
   });

   it("reads a DuckDB describe that fails to load an extension or a remote file as catalog_query_failed, never not_found", async () => {
      for (const message of [
         "IO Error: Extension httpfs not found",
         "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
      ]) {
         const { reading } = await readingOf("duckdb", "t", new Error(message));
         expect(reading).toMatchObject({ unread: "catalog_query_failed" });
      }
   });
});

describe("R-13: the read's one budget", () => {
   it("reads a DuckDB relation that does not exist as not_found, without retrying", async () => {
      let calls = 0;
      const connection = new Proxy(duckdb, {
         get(target, prop, receiver) {
            if (prop === "runSQL") {
               return (...args: Parameters<Connection["runSQL"]>) => {
                  calls++;
                  return target.runSQL(...args);
               };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
         },
      });
      expect(
         (await read(["no_such_relation"], connection, true))[
            key("no_such_relation")
         ],
      ).toEqual({ unread: "not_found" });
      expect(calls).toBe(1);
   });

   it("bounds the whole read, retries included, by one timeout", async () => {
      let calls = 0;
      const connection = {
         dialectName: "standardsql",
         runSQL: () => {
            calls++;
            // The first attempt fails, the retry never answers. The failure
            // comes well inside the budget so a loaded runner still retries.
            return calls === 1
               ? new Promise((_, reject) =>
                    setTimeout(() => reject(new Error("unavailable")), 50),
                 )
               : new Promise(() => undefined);
         },
      } as unknown as Connection;
      const started = Date.now();
      const readings = await readUpstreamSchemas({
         tables: [{ connectionName: "w", table: "p.ds.t" }],
         connection: async () => connection,
         refresh: true,
         timeoutMs: 2_000,
      });
      expect(calls).toBe(2);
      expect(
         readings[upstreamTableKey({ connectionName: "w", table: "p.ds.t" })],
      ).toMatchObject({ unread: "timed_out" });
      // Bounded by the one budget, retries included (with slack for a loaded runner).
      expect(Date.now() - started).toBeLessThan(4_000);
   });
});

describe("a plan's reading remembered from a capture", () => {
   it("answers a capture's not_found as itself, never the table's old columns", async () => {
      await duckdb.runSQL("CREATE TABLE t_gone AS SELECT 1 AS n");
      // The table's last reading, from an earlier load.
      await read(["t_gone"], duckdb, true);
      await duckdb.runSQL("DROP TABLE t_gone");
      // The capture reads it unrecorded: the table is gone.
      const captured = await readUpstreamSchemas({
         tables: [{ connectionName: "duckdb", table: "t_gone" }],
         connection: async () => duckdb,
         refresh: true,
         recordReading: false,
         timeoutMs: 5_000,
      });
      expect(captured[key("t_gone")]).toEqual({ unread: "not_found" });
      for (const refresh of [true, false]) {
         const planned = await readUpstreamSchemas({
            tables: [{ connectionName: "duckdb", table: "t_gone" }],
            connection: async () => duckdb,
            refresh,
            remember: captured,
            timeoutMs: 5_000,
         });
         expect(planned[key("t_gone")]).toEqual({ unread: "not_found" });
      }
   });

   it("answers a capture's failed read with the table's last columns, under a refresh too, as a failed read would", async () => {
      await duckdb.runSQL("CREATE TABLE t_kept AS SELECT 1 AS n");
      // Another load recorded the table's columns after the capture failed.
      await read(["t_kept"], duckdb, true);
      const failed = { [key("t_kept")]: { unread: "timed_out" as const } };
      for (const refresh of [true, false]) {
         const planned = await readUpstreamSchemas({
            tables: [{ connectionName: "duckdb", table: "t_kept" }],
            connection: async () => duckdb,
            refresh,
            remember: failed,
            timeoutMs: 5_000,
         });
         expect(planned[key("t_kept")]).toMatchObject({
            columns: [{ name: "n", nativeType: "INTEGER" }],
         });
      }
   });

   it("gives way to a table's last columns outside a refresh, which then stand in for what it holds", async () => {
      await duckdb.runSQL("CREATE TABLE t_older AS SELECT 1 AS n");
      const last = (await read(["t_older"], duckdb, true))[key("t_older")];
      const planned = async (nativeType: string) =>
         (
            await readUpstreamSchemas({
               tables: [{ connectionName: "duckdb", table: "t_older" }],
               connection: async () => duckdb,
               refresh: false,
               remember: {
                  [key("t_older")]: { columns: [{ name: "n", nativeType }] },
               },
               timeoutMs: 5_000,
            })
         )[key("t_older")];
      expect(await planned("VARCHAR")).toEqual({ ...last, standIn: true });
      expect(await planned("INTEGER")).toEqual(last);
   });

   it("is not kept when it was read on a connection since replaced", async () => {
      await duckdb.runSQL("CREATE TABLE t_moved AS SELECT 1 AS n");
      const digestsRead = new Map<string, string>();
      await readUpstreamSchemas({
         tables: [{ connectionName: "duckdb", table: "t_moved" }],
         connection: async () => duckdb,
         refresh: true,
         recordReading: false,
         digestsRead,
         timeoutMs: 5_000,
      });
      const current = digestsRead.get("duckdb")!;
      // A reading the capture made on connection A, now remembered on B.
      const fromA = {
         [key("t_moved")]: {
            columns: [{ name: "n", nativeType: "VARCHAR" }],
         },
      };
      const planned = await readUpstreamSchemas({
         tables: [{ connectionName: "duckdb", table: "t_moved" }],
         connection: async () => duckdb,
         refresh: true,
         remember: fromA,
         rememberDigests: { [key("t_moved")]: `${current}-other` },
         timeoutMs: 5_000,
      });
      expect(planned[key("t_moved")]).toEqual({
         columns: [{ name: "n", nativeType: "INTEGER" }],
         dialect: "duckdb",
      });
      // On the same connection, it is kept.
      const same = await readUpstreamSchemas({
         tables: [{ connectionName: "duckdb", table: "t_moved" }],
         connection: async () => duckdb,
         refresh: true,
         remember: fromA,
         rememberDigests: { [key("t_moved")]: current },
         timeoutMs: 5_000,
      });
      expect(same[key("t_moved")]).toEqual(fromA[key("t_moved")]);
   });
});

describe("what a failed upstream read logs", () => {
   /** `duckdb`, whose describe fails echoing a DSN with its password. */
   const leaking = new Proxy(duckdb, {
      get(target, prop, receiver) {
         if (prop === "runSQL") {
            return () =>
               Promise.reject(
                  new Error(
                     "IO Error: attach postgres://admin:hunter2pg@h/db failed; password=hunter2kw",
                  ),
               );
         }
         const value = Reflect.get(target, prop, receiver);
         return typeof value === "function" ? value.bind(target) : value;
      },
   });

   it("names the package, connection and table on each line, and never the driver's message; the reading's detail is redacted", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      let readings;
      let lines: [string, Record<string, unknown>][];
      try {
         readings = await readUpstreamSchemas({
            tables: [{ connectionName: "duckdb", table: "t_logged" }],
            connection: async () => leaking,
            refresh: true,
            timeoutMs: 5_000,
            packageName: "sales",
         });
         lines = (
            warn.mock.calls as unknown as [string, Record<string, unknown>][]
         ).map(([message, fields]) => [message, fields]);
      } finally {
         warn.mockRestore();
      }
      const described = lines.filter(
         ([message]) => message === "Upstream relation could not be described",
      );
      // One line per attempt: the first and its two retries.
      expect(described.map(([, fields]) => fields)).toEqual(
         [1, 2, 3].map((attempt) => ({
            packageName: "sales",
            connectionName: "duckdb",
            table: "t_logged",
            attempt,
            code: expect.any(String),
         })),
      );
      const unread = lines.filter(([message]) =>
         message.startsWith("Upstream table's columns could not be read"),
      );
      expect(unread).toHaveLength(1);
      expect(unread[0][1]).toMatchObject({
         packageName: "sales",
         connectionName: "duckdb",
         table: "t_logged",
         reason: "describe_failed",
         code: expect.any(String),
      });
      for (const [, fields] of [...described, ...unread]) {
         expect(fields).not.toHaveProperty("detail");
         const text = JSON.stringify(fields);
         for (const leak of ["hunter2pg", "hunter2kw", "attach postgres"]) {
            expect(text).not.toContain(leak);
         }
      }
      const reading = readings[key("t_logged")] as { detail?: string };
      expect(reading.detail).toContain("failed");
      expect(reading.detail).not.toContain("hunter2pg");
      expect(reading.detail).not.toContain("hunter2kw");
   });
});
