// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A catalog read at load, publish or bind that this server's own session
 * broker turns away (a full metadata lane: ConnectionPoolExhaustedError,
 * cause `lane`) says nothing of the table. It is marked `brokerRefused`, sent
 * again within the request's deadline, and never read as a failure of the
 * table: the plan leaves its sources out unrefused
 * (`upstream_check_incomplete`) and the bind keeps a bound table on its
 * contract (0.25.5).
 */
import { describe, expect, it } from "bun:test";
import { ConnectionPoolExhaustedError } from "../../../errors";
import { SessionBroker } from "../../sessions/broker";
import { withPackageLoadDeadline } from "../../core/package_load_deadline";
import { upstreamTableKey } from "../domain/upstream_schemas";
import {
   readTableCollations,
   readTableColumns,
   withCollations,
} from "./database_column_read";
import { readUpstreamSchemas } from "./upstream_schema_read";

/**
 * A broker member on a database with a cap of 3, whose one metadata
 * session (the lane's ceiling at that cap) a catalog read holds, and a
 * Postgres connection whose catalog read asks that broker for a session.
 */
async function fullMetadataLane(
   answer: () => Record<string, unknown>[],
   waitMs = 50,
   dialectName = "postgres",
) {
   const broker = new SessionBroker(() => ({
      queryPoolSize: 1,
      buildPoolSize: 1,
      total: 64,
      waitMs,
      queueMax: 100,
      idleMs: 10_000,
      maxLifetimeMs: 0,
      loginsPerSecond: 100,
      loginBurst: 100,
      breaker: true,
   }));
   const member = broker.register<object>({
      role: "catalog",
      groupKey: "g",
      connectionName: "pg",
      reuse: true,
      driver: {
         open: async () => ({}),
         reset: async () => undefined,
         lend: async () => undefined,
         cancel: async () => undefined,
         close: () => undefined,
         broken: () => false,
         isRefusal: () => false,
      },
   });
   const held = await member.acquire("metadata", "load");
   let reads = 0;
   const connection = {
      dialectName,
      runSQL: async () => {
         reads++;
         const lease = await member.acquire("metadata", "bind");
         lease.release();
         return { rows: answer(), totalRows: 0 };
      },
   };
   return { member, held, connection, reads: () => reads };
}

const TABLE = "public.deals";
const COLUMN = { name: "id", type: "bigint", attnum: 1 };

describe("a catalog read a full metadata lane turns away", () => {
   it("is the catalog connection's refusal, the 0.25.4 regression's cause", async () => {
      const { member, held } = await fullMetadataLane(() => []);
      const refusal = await member.acquire("metadata", "bind").then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(refusal).toBeInstanceOf(ConnectionPoolExhaustedError);
      // The catalog connection's query pool is full.
      expect((refusal as ConnectionPoolExhaustedError).pool?.cause).toBe("cap");
      held.release();
      await member.close();
   });

   it("reads as brokerRefused, never as a failure of the table", async () => {
      const lane = await fullMetadataLane(() => []);
      const observed = await readTableColumns({
         tables: [{ key: "t", connectionName: "pg", tableName: TABLE }],
         connection: async () => lane.connection as never,
         timeoutMs: 300,
      });
      // Its wait for a session runs to its own bound (docs/database-sessions.md
      // §4), so it ends as a timed-out read the broker turned away.
      expect(observed.get("t")).toMatchObject({
         unread: "timed_out",
         transient: true,
         brokerRefused: true,
      });
      lane.held.release();
      await lane.member.close();
   });

   it("waits for a session within its bound, and reads the table once the catalog connection frees", async () => {
      const lane = await fullMetadataLane(() => [{ key: "t", ...COLUMN }]);
      setTimeout(() => lane.held.release(), 300);
      const observed = await readTableColumns({
         tables: [{ key: "t", connectionName: "pg", tableName: TABLE }],
         connection: async () => lane.connection as never,
         timeoutMs: 5_000,
      });
      expect(observed.get("t")).toMatchObject({
         columns: [{ name: "id", nativeType: "bigint" }],
      });
      // Its wait runs to its bound, so one read gets the freed session.
      expect(lane.reads()).toBeGreaterThanOrEqual(1);
      await lane.member.close();
   });

   it("leaves a bound table's collations unread as brokerRefused", () => {
      const columns = new Map([
         [
            "t",
            {
               dialect: "postgres",
               columns: [{ name: "id", type: "BIGINT", nativeType: "bigint" }],
            },
         ],
      ]);
      expect(
         withCollations([{ key: "t" }], columns, new Map(), new Set(["t"])).get(
            "t",
         ),
      ).toMatchObject({
         unread: "catalog_query_failed",
         brokerRefused: true,
      });
   });
});

describe("a collation read the broker turns away, then fails on its own", () => {
   it("is no longer marked brokerRefused", async () => {
      let calls = 0;
      const refusedKeys = new Set<string>();
      await readTableCollations({
         tables: [{ key: "t", connectionName: "pg", tableName: TABLE }],
         connection: async () =>
            ({
               dialectName: "postgres",
               runSQL: async () => {
                  calls++;
                  if (calls === 1) {
                     throw ConnectionPoolExhaustedError.forSessions({
                        connection: "pg",
                        lane: "metadata",
                        class: "query",
                        catalogConnection: true,
                        cap: 3,
                        inUse: 1,
                        waiting: 1,
                        waitedMs: 50,
                        cause: "cap",
                     });
                  }
                  throw new Error("permission denied for table deals");
               },
            }) as never,
         timeoutMs: 3_000,
         brokerRefused: refusedKeys,
      });
      expect(calls).toBe(2);
      expect([...refusedKeys]).toEqual([]);
   });

   it("is no longer marked brokerRefused once a read is admitted, a table absent from its result included", async () => {
      let calls = 0;
      const refusedKeys = new Set<string>();
      await readTableCollations({
         tables: [{ key: "t", connectionName: "pg", tableName: TABLE }],
         connection: async () =>
            ({
               dialectName: "postgres",
               runSQL: async () => {
                  calls++;
                  if (calls === 1) {
                     throw ConnectionPoolExhaustedError.forSessions({
                        connection: "pg",
                        lane: "metadata",
                        class: "query",
                        catalogConnection: true,
                        cap: 3,
                        inUse: 1,
                        waiting: 1,
                        waitedMs: 50,
                        cause: "cap",
                     });
                  }
                  return { rows: [], totalRows: 0 };
               },
            }) as never,
         timeoutMs: 3_000,
         brokerRefused: refusedKeys,
      });
      expect(calls).toBe(2);
      expect([...refusedKeys]).toEqual([]);
   });
});

describe("a catalog read whose other batches the broker turns away", () => {
   it("leaves a batch the read's deadline then left unsent incomplete, never a verdict", async () => {
      // Two schemas, two batches, read one at a time. The first is turned
      // away as the shared deadline passes (the clock moved past it), so the
      // second is never sent.
      const realNow = Date.now;
      const deadline = realNow() + 5_000;
      let sent = 0;
      try {
         const observed = await readTableColumns({
            tables: [
               { key: "a", connectionName: "w", tableName: "db1.s.t" },
               { key: "b", connectionName: "w", tableName: "db2.s.t" },
            ],
            connection: async () =>
               ({
                  dialectName: "snowflake",
                  runSQL: async () => {
                     sent++;
                     Date.now = () => realNow() + 10_000;
                     throw ConnectionPoolExhaustedError.forSessions({
                        connection: "w",
                        lane: "metadata",
                        class: "query",
                        catalogConnection: true,
                        cap: 3,
                        inUse: 1,
                        waiting: 1,
                        waitedMs: 50,
                        cause: "cap",
                     });
                  },
               }) as never,
            concurrency: 1,
            timeoutMs: 5_000,
            deadline,
         });
         expect(sent).toBe(1);
         expect(observed.get("a")).toMatchObject({ brokerRefused: true });
         expect(observed.get("b")).toMatchObject({
            unread: "timed_out",
            brokerRefused: true,
         });
      } finally {
         Date.now = realNow;
      }
   });
});

describe("an upstream read at load a full metadata lane turns away", () => {
   const key = upstreamTableKey({ connectionName: "pg", table: TABLE });

   it("waits, past its own budget, until the load's deadline, then reads the table", async () => {
      const lane = await fullMetadataLane(() => [{ key, ...COLUMN }]);
      // Freed after the read's own 200 ms budget and its fixed retries.
      setTimeout(() => lane.held.release(), 1_500);
      const readings = await withPackageLoadDeadline(
         "p",
         () =>
            readUpstreamSchemas({
               tables: [{ connectionName: "pg", table: TABLE }],
               connection: async () => lane.connection as never,
               refresh: true,
               timeoutMs: 200,
            }),
         { startedAt: performance.now() },
      );
      expect(readings[key]).toEqual({
         columns: [{ name: "id", nativeType: "bigint" }],
         dialect: "postgres",
      });
      await lane.member.close();
   });

   it("with no earlier reading, reads as brokerRefused when it never gets a session", async () => {
      const lane = await fullMetadataLane(() => [{ key, ...COLUMN }]);
      const readings = await readUpstreamSchemas({
         tables: [{ connectionName: "pg", table: TABLE }],
         connection: async () => lane.connection as never,
         refresh: true,
         timeoutMs: 200,
      });
      expect(readings[key]).toMatchObject({
         unread: "timed_out",
         brokerRefused: true,
      });
      lane.held.release();
      await lane.member.close();
   });
});
