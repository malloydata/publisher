// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { InfoConnection, TableSourceDef } from "@malloydata/malloy";
import { BaseConnection } from "@malloydata/malloy/connection";
import {
   SCHEMA_FETCH_CONCURRENCY,
   fetchSchemaForTablesBounded,
} from "./schema_fetch_concurrency";

type Deferred = {
   resolve: (v: TableSourceDef | string) => void;
   reject: (e: Error) => void;
};

/**
 * A connection on Malloy's default per-table path whose every table read is
 * a promise the test settles, so the number in flight is observed exactly.
 */
class FakeConnection extends BaseConnection {
   name = "fake";
   dialectName: string;
   pending = new Map<string, Deferred>();
   started: string[] = [];
   inFlight = 0;
   maxInFlight = 0;
   private waiters: Array<() => void> = [];

   constructor(dialectName = "postgres") {
      super();
      this.dialectName = dialectName;
   }

   fetchTableSchema(
      tableKey: string,
      _tablePath: string,
   ): Promise<TableSourceDef | string> {
      this.started.push(tableKey);
      this.inFlight++;
      this.maxInFlight = Math.max(this.maxInFlight, this.inFlight);
      const p = new Promise<TableSourceDef | string>((resolve, reject) => {
         this.pending.set(tableKey, { resolve, reject });
      }).finally(() => {
         this.inFlight--;
      });
      for (const w of this.waiters.splice(0)) w();
      return p;
   }

   /** Resolves once `n` reads have started. */
   async untilStarted(n: number): Promise<void> {
      while (this.started.length < n) {
         await new Promise<void>((r) => this.waiters.push(r));
      }
   }

   def(key: string): TableSourceDef {
      return {
         type: "table",
         name: key,
         tablePath: key,
         connection: "fake",
         dialect: this.dialectName,
         fields: [],
      } as unknown as TableSourceDef;
   }

   // Not part of the surface under test; satisfy the abstract class.
   runSQL(): Promise<never> {
      throw new Error("not used");
   }
   getDigest(): string {
      return "fake";
   }
   fetchSelectSchema(): Promise<never> {
      throw new Error("not used");
   }
}

const asInfo = (c: unknown) => c as InfoConnection;
const tablesOf = (n: number) =>
   Object.fromEntries(
      Array.from({ length: n }, (_, i) => [`k${i}`, `schema.t${i}`]),
   );
const flush = () => new Promise<void>((r) => setTimeout(r, 0));

describe("fetchSchemaForTablesBounded", () => {
   it("reads at most K tables at once, more than one, and returns them all", async () => {
      const conn = new FakeConnection();
      const tables = tablesOf(10);
      const run = fetchSchemaForTablesBounded(asInfo(conn), tables, {});
      await conn.untilStarted(SCHEMA_FETCH_CONCURRENCY);
      await flush();
      expect(conn.inFlight).toBe(SCHEMA_FETCH_CONCURRENCY);
      expect(conn.started.length).toBe(SCHEMA_FETCH_CONCURRENCY);
      // Finish them one by one; the next starts as each frees a slot.
      for (let done = 0; done < 10; done++) {
         await conn.untilStarted(Math.min(10, done + SCHEMA_FETCH_CONCURRENCY));
         const key = conn.started[done];
         conn.pending.get(key)!.resolve(conn.def(key));
         await flush();
      }
      const result = await run;
      expect(conn.maxInFlight).toBe(SCHEMA_FETCH_CONCURRENCY);
      expect(conn.maxInFlight).toBeGreaterThan(1);
      expect(Object.keys(result.schemas)).toEqual(Object.keys(tables));
      expect(result.errors).toEqual({});
   });

   it("reports a failing table under its key and still returns the others", async () => {
      const conn = new FakeConnection();
      const tables = tablesOf(3);
      const run = fetchSchemaForTablesBounded(asInfo(conn), tables, {});
      await conn.untilStarted(3);
      conn.pending.get("k0")!.resolve(conn.def("k0"));
      conn.pending.get("k1")!.reject(new Error("permission denied for k1"));
      conn.pending.get("k2")!.resolve("table k2 does not exist");
      const result = await run;
      expect(Object.keys(result.schemas)).toEqual(["k0"]);
      expect(result.errors).toEqual({
         k1: "permission denied for k1",
         k2: "table k2 does not exist",
      });
   });

   it("calls a connection that batches itself once with every table", async () => {
      const calls: Array<Record<string, string>> = [];
      const batching = {
         dialectName: "postgres",
         fetchSchemaForTables: async (tables: Record<string, string>) => {
            calls.push(tables);
            return {
               schemas: Object.fromEntries(
                  Object.keys(tables).map((k) => [k, { name: k }]),
               ),
               errors: {},
            };
         },
      };
      const tables = tablesOf(10);
      const result = await fetchSchemaForTablesBounded(
         asInfo(batching),
         tables,
         {},
      );
      expect(calls).toEqual([tables]);
      expect(Object.keys(result.schemas)).toEqual(Object.keys(tables));
   });

   it("keeps a DuckDB connection on one call with every table", async () => {
      const conn = new FakeConnection("duckdb");
      const tables = tablesOf(6);
      const run = fetchSchemaForTablesBounded(asInfo(conn), tables, {});
      await conn.untilStarted(1);
      await flush();
      // The default path reads one table at a time.
      expect(conn.inFlight).toBe(1);
      for (let i = 0; i < 6; i++) {
         await conn.untilStarted(i + 1);
         conn.pending.get(conn.started[i])!.resolve(conn.def(conn.started[i]));
         await flush();
      }
      await run;
      expect(conn.maxInFlight).toBe(1);
   });

   it("returns results in the request's key order whatever order reads finish in", async () => {
      const conn = new FakeConnection();
      const tables = tablesOf(4);
      const run = fetchSchemaForTablesBounded(asInfo(conn), tables, {});
      await conn.untilStarted(4);
      for (const key of ["k3", "k1", "k2", "k0"]) {
         conn.pending.get(key)!.resolve(conn.def(key));
         await flush();
      }
      const result = await run;
      expect(Object.keys(result.schemas)).toEqual(["k0", "k1", "k2", "k3"]);
      for (const k of Object.keys(tables)) {
         expect((result.schemas[k] as TableSourceDef).name).toBe(k);
      }
   });
});
