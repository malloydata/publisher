// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// F-03: whether a database table's container exists, read per dialect: a
// BigQuery dataset in the project the container names (else the
// connection's) and in the connection's location; a Postgres, Snowflake or
// DuckDB schema. A read that fails refuses nothing.

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../../logger";
import {
   type TargetContainerConnection,
   targetContainerKey,
} from "../domain/target_containers";
import { ConnectionPoolExhaustedError } from "../../../errors";
import { SessionBroker } from "../../sessions/broker";
import { backgroundWorkInFlight } from "../../core/background_work";
import {
   readTargetContainer,
   readTargetContainerOrUnread,
   readTargetContainers,
} from "./target_container_read";

/** A BigQuery connection over a fake client, recording each dataset read. */
function bigQuery(opts: {
   datasets: Record<string, { location: string }>;
   /** The billing project, the client's own (db-bigquery's billingProjectId). */
   billingProjectId?: string;
   /** The connection's configured default project; else billing. */
   defaultProjectId?: string;
   location?: string;
   fail?: Error;
   /** Each read takes this long (it takes no cancel); `Infinity` never settles. */
   delayMs?: number;
   /** Per dataset id, over `delayMs`. */
   delays?: Record<string, number>;
}) {
   const inFlight = { now: 0, peak: 0 };
   const reads: { id: string; projectId?: string }[] = [];
   const billing = opts.billingProjectId ?? "home";
   const connection = {
      dialectName: "standardsql",
      projectId: opts.defaultProjectId ?? billing,
      billingProjectId: billing,
      location: opts.location,
      runSQL: async () => {
         throw new Error("no SQL expected");
      },
      bigQuery: {
         projectId: billing,
         dataset(id: string, options?: { projectId?: string }) {
            reads.push({ id, projectId: options?.projectId });
            return {
               async getMetadata() {
                  const delayMs = opts.delays?.[id] ?? opts.delayMs;
                  if (delayMs !== undefined) {
                     inFlight.now++;
                     inFlight.peak = Math.max(inFlight.peak, inFlight.now);
                     try {
                        await new Promise((r) =>
                           Number.isFinite(delayMs)
                              ? setTimeout(r, delayMs)
                              : undefined,
                        );
                     } finally {
                        inFlight.now--;
                     }
                  }
                  if (opts.fail) throw opts.fail;
                  const found =
                     opts.datasets[`${options?.projectId ?? billing}.${id}`];
                  if (!found) {
                     throw Object.assign(new Error("Not found: Dataset"), {
                        code: 404,
                     });
                  }
                  return [found];
               },
            };
         },
      },
   };
   return {
      connection: connection as unknown as TargetContainerConnection,
      reads,
      inFlight,
   };
}

describe("BigQuery: a dataset's metadata", () => {
   it("reads a one-part container in the connection's project", async () => {
      const { connection, reads } = bigQuery({
         datasets: { "home.analytics": { location: "US" } },
      });
      expect(await readTargetContainer(connection, "analytics")).toEqual({
         found: true,
         location: "US",
      });
      expect(reads).toEqual([{ id: "analytics", projectId: "home" }]);
   });

   it("reads a project-qualified container in the project it names", async () => {
      const { connection, reads } = bigQuery({
         datasets: { "other.reports": { location: "US" } },
      });
      expect(await readTargetContainer(connection, "other.reports")).toEqual({
         found: true,
         location: "US",
      });
      expect(reads).toEqual([{ id: "reports", projectId: "other" }]);
   });

   it("keeps a domain-scoped project id whole", async () => {
      const { connection, reads } = bigQuery({ datasets: {} });
      await readTargetContainer(connection, "example.com:proj.reports");
      expect(reads).toEqual([{ id: "reports", projectId: "example.com:proj" }]);
   });

   it("reads a missing dataset as not found, naming the project it read", async () => {
      const { connection } = bigQuery({ datasets: {} });
      expect(await readTargetContainer(connection, "no_such_dataset")).toEqual({
         notFound: true,
         project: "home",
      });
      expect(await readTargetContainer(connection, "p2.ds")).toEqual({
         notFound: true,
      });
   });

   // db-bigquery runs DDL through createQueryJob with no projectId and no
   // defaultDataset, so `CREATE TABLE ds.t` lands in the billing project,
   // not the connection's default projectId.
   describe("a default project other than the billing project", () => {
      const projects = {
         billingProjectId: "billing",
         defaultProjectId: "data",
      };

      it("reads a two-part name's dataset in the billing project", async () => {
         const { connection, reads } = bigQuery({
            ...projects,
            datasets: { "billing.analytics": { location: "US" } },
         });
         expect(await readTargetContainer(connection, "analytics")).toEqual({
            found: true,
            location: "US",
         });
         expect(reads).toEqual([{ id: "analytics", projectId: "billing" }]);
      });

      it("refuses a dataset only the default project holds, naming the billing project", async () => {
         const { connection } = bigQuery({
            ...projects,
            datasets: { "data.analytics": { location: "US" } },
         });
         expect(await readTargetContainer(connection, "analytics")).toEqual({
            notFound: true,
            project: "billing",
         });
      });

      it("reads a three-part name's dataset in the project it names", async () => {
         const { connection, reads } = bigQuery({
            ...projects,
            datasets: { "data.analytics": { location: "US" } },
         });
         expect(
            await readTargetContainer(connection, "data.analytics"),
         ).toEqual({ found: true, location: "US" });
         expect(reads).toEqual([{ id: "analytics", projectId: "data" }]);
      });
   });

   it("reads a dataset in another location than the connection's as a mismatch", async () => {
      const { connection } = bigQuery({
         datasets: { "home.eu_ds": { location: "EU" } },
         location: "US",
      });
      expect(await readTargetContainer(connection, "eu_ds")).toEqual({
         otherLocation: { location: "EU", expected: "US" },
      });
   });

   it("compares locations whatever their case, and not at all when the connection declares none", async () => {
      const { connection } = bigQuery({
         datasets: { "home.ds": { location: "us" } },
         location: "US",
      });
      expect(await readTargetContainer(connection, "ds")).toEqual({
         found: true,
         location: "us",
      });
      const undeclared = bigQuery({
         datasets: { "home.ds": { location: "EU" } },
      });
      expect(await readTargetContainer(undeclared.connection, "ds")).toEqual({
         found: true,
         location: "EU",
      });
   });
});

describe("readTargetContainers", () => {
   it("reads each (connection, container) once", async () => {
      const { connection, reads } = bigQuery({
         datasets: { "home.analytics": { location: "US" } },
      });
      const containers = [
         { connectionName: "bq", container: "analytics" },
         { connectionName: "bq", container: "analytics" },
      ];
      const readings = await readTargetContainers({
         containers,
         connection: async () => connection,
      });
      expect(reads).toHaveLength(1);
      expect(readings[targetContainerKey(containers[0])]).toEqual({
         found: true,
         location: "US",
      });
   });

   it("reads a failed read, or a connection that does not resolve, as unread (fail open)", async () => {
      const { connection } = bigQuery({
         datasets: {},
         fail: Object.assign(new Error("Access Denied"), { code: 403 }),
      });
      const a = { connectionName: "bq", container: "analytics" };
      const b = { connectionName: "gone", container: "analytics" };
      const readings = await readTargetContainers({
         containers: [a, b],
         connection: async (name) => {
            if (name === "gone") throw new Error("no such connection");
            return connection;
         },
      });
      expect(readings[targetContainerKey(a)]).toEqual({ unread: true });
      expect(readings[targetContainerKey(b)]).toEqual({ unread: true });
   });

   it("reads a read that outlives its timeout as unread", async () => {
      const slow = {
         dialectName: "postgres",
         runSQL: () => new Promise(() => {}),
      } as unknown as TargetContainerConnection;
      const target = { connectionName: "pg", container: "s" };
      const readings = await readTargetContainers({
         containers: [target],
         connection: async () => slow,
         timeoutMs: 20,
      });
      expect(readings[targetContainerKey(target)]).toEqual({ unread: true });
   });
});

describe("a container read answered at its timeout", () => {
   it("keeps its slot until the read settles, so no more than four run at once", async () => {
      const { connection, inFlight } = bigQuery({
         datasets: {},
         // Past its timeout, well inside twice it.
         delayMs: 260,
      });
      const containers = ["a", "b", "c", "d", "e", "f"].map((c) => ({
         connectionName: "bq",
         container: c,
      }));
      const readings = await readTargetContainers({
         containers,
         connection: async () => connection,
         timeoutMs: 200,
      });
      for (const c of containers) {
         expect(readings[targetContainerKey(c)]).toEqual({ unread: true });
      }
      expect(inFlight.peak).toBe(4);
   });

   it("lets a read that never settles go at twice its timeout, and warns", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const { connection, reads } = bigQuery({
            datasets: {},
            delayMs: Infinity,
         });
         // Five: the fifth read waits for a slot the four hold.
         const containers = ["a", "b", "c", "d", "e"].map((c) => ({
            connectionName: "bq",
            container: c,
         }));
         const readings = await readTargetContainers({
            containers,
            connection: async () => connection,
            timeoutMs: 50,
         });
         expect(reads).toHaveLength(5);
         for (const c of containers) {
            expect(readings[targetContainerKey(c)]).toEqual({ unread: true });
         }
         expect(
            warn.mock.calls.some(([message]) =>
               String(message).startsWith("Releasing a container read's slot"),
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
   });

   it("stops holding slots once the last read has started", async () => {
      const warn = spyOn(logger, "warn");
      try {
         // a settles past its timeout and frees the slot e takes; b, c and
         // d never settle; e answers at once.
         const { connection } = bigQuery({
            datasets: {},
            delays: { a: 220, b: Infinity, c: Infinity, d: Infinity, e: 0 },
         });
         const containers = ["a", "b", "c", "d", "e"].map((c) => ({
            connectionName: "bq",
            container: c,
         }));
         const readings = await readTargetContainers({
            containers,
            connection: async () => connection,
            timeoutMs: 200,
         });
         for (const c of containers.slice(0, 4)) {
            expect(readings[targetContainerKey(c)]).toEqual({ unread: true });
         }
         // e was read: the dataset does not exist.
         expect(readings[targetContainerKey(containers[4])]).toMatchObject({
            notFound: true,
         });
         const released = () =>
            warn.mock.calls.filter(([message]) =>
               String(message).startsWith("Releasing a container read's slot"),
            ).length;
         // Answered before b, c and d's bound, and none of them is let go
         // with a warning afterwards: nothing waits for their slots.
         expect(released()).toBe(0);
         await new Promise((r) => setTimeout(r, 300));
         expect(released()).toBe(0);
      } finally {
         warn.mockRestore();
      }
   });

   it("answers once every reading is known, without waiting for the last reads to settle", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const { connection } = bigQuery({ datasets: {}, delayMs: Infinity });
         const target = { connectionName: "bq", container: "a" };
         const readings = await readTargetContainers({
            containers: [target],
            connection: async () => connection,
            timeoutMs: 50,
         });
         expect(readings[targetContainerKey(target)]).toEqual({
            unread: true,
         });
         // Nothing was held, so nothing is let go.
         await new Promise((r) => setTimeout(r, 150));
         expect(
            warn.mock.calls.some(([message]) =>
               String(message).startsWith("Releasing a container read's slot"),
            ),
         ).toBe(false);
      } finally {
         warn.mockRestore();
      }
   });
});

/** A SQL connection answering every statement with `rows`, recording each. */
function sqlConnection(dialectName: string, rows: Record<string, unknown>[]) {
   const statements: string[] = [];
   const connection = {
      dialectName,
      runSQL: async (sql: string) => {
         statements.push(sql);
         return { rows };
      },
   } as unknown as TargetContainerConnection;
   return { connection, statements };
}

describe("Postgres and Snowflake: the catalog's schemas", () => {
   it("Postgres: counts pg_namespace in the connection's database", async () => {
      const none = sqlConnection("postgres", [{ db: "app", n: 0 }]);
      expect(await readTargetContainer(none.connection, "anal'ytics")).toEqual({
         notFound: true,
      });
      expect(none.statements[0]).toContain("pg_catalog.pg_namespace");
      expect(none.statements[0]).toContain("nspname = 'anal''ytics'");
      const one = sqlConnection("postgres", [{ db: "app", n: 1 }]);
      expect(await readTargetContainer(one.connection, "app.s")).toEqual({
         found: true,
      });
   });

   it("Postgres: leaves a container in another database unchecked", async () => {
      const other = sqlConnection("postgres", [{ db: "app", n: 0 }]);
      expect(
         await readTargetContainer(other.connection, "elsewhere.s"),
      ).toEqual({ unread: true });
   });

   it("Snowflake: reads the named database's information_schema, its column in any case", async () => {
      const none = sqlConnection("snowflake", [{ N: 0 }]);
      expect(await readTargetContainer(none.connection, "DB.REPORTS")).toEqual({
         notFound: true,
      });
      expect(none.statements[0]).toContain('"DB".information_schema.schemata');
      expect(none.statements[0]).toContain("schema_name = 'REPORTS'");
      const one = sqlConnection("snowflake", [{ N: 1 }]);
      expect(await readTargetContainer(one.connection, "REPORTS")).toEqual({
         found: true,
      });
   });

   it("reads an answer with no row as unread, and leaves other dialects unchecked", async () => {
      const empty = sqlConnection("postgres", []);
      expect(await readTargetContainer(empty.connection, "s")).toEqual({
         unread: true,
      });
      const trino = sqlConnection("trino", [{ n: 0 }]);
      expect(await readTargetContainer(trino.connection, "s")).toEqual({
         unread: true,
      });
      expect(trino.statements).toEqual([]);
   });
});

describe("DuckDB: duckdb_schemas()", () => {
   let duckdb: DuckDBConnection;
   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      await duckdb.runSQL("CREATE SCHEMA analytics");
      await duckdb.runSQL("ATTACH ':memory:' AS side");
   });
   afterAll(async () => {
      await duckdb.close();
   });

   it("finds a schema, case-insensitively, and not one that does not exist", async () => {
      expect(await readTargetContainer(duckdb, "Analytics")).toEqual({
         found: true,
      });
      expect(await readTargetContainer(duckdb, "nope")).toEqual({
         notFound: true,
      });
   });

   it("reads a one-part container as an attached database too, as CREATE TABLE db.t does", async () => {
      expect(await readTargetContainer(duckdb, "side")).toEqual({
         found: true,
      });
      expect(await readTargetContainer(duckdb, "side.main")).toEqual({
         found: true,
      });
      expect(await readTargetContainer(duckdb, "side.nope")).toEqual({
         notFound: true,
      });
   });
});

describe("a build's container precheck", () => {
   const refused = ConnectionPoolExhaustedError.forSessions({
      connection: "pg",
      lane: "metadata",
      class: "query",
      catalogConnection: true,
      cap: 5,
      inUse: 5,
      waiting: 1,
      waitedMs: 10_000,
      cause: "cap",
   });
   const failing = async () =>
      ({
         dialectName: "postgres",
         runSQL: async () => {
            throw refused;
         },
      }) as never;
   const target = { connectionName: "pg", container: "public" };

   it("throws the broker's refusal for a build, so the build fails as retryable", async () => {
      await expect(
         readTargetContainerOrUnread(failing, target, {
            throwPoolExhausted: true,
         }),
      ).rejects.toBe(refused);
   });

   it("reads it as unread for a planning read", async () => {
      expect(await readTargetContainerOrUnread(failing, target)).toEqual({
         unread: true,
      });
   });

   it("throws a pool refusal for a build whose check timed out still waiting for a session", async () => {
      const broker = new SessionBroker(() => ({
         queryPoolSize: 1,
         buildPoolSize: 2,
         total: 64,
         waitMs: 60_000,
         queueMax: 100,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      // The connection's catalog connection, which its catalog reads take.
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
      const held = await member.acquire("metadata", "q");
      const queued = async () =>
         ({
            dialectName: "postgres",
            // Asks the broker for a session, as a brokered connection does.
            runSQL: async () => {
               await member.acquire("metadata", "container");
               return { rows: [] };
            },
         }) as never;
      try {
         await expect(
            readTargetContainerOrUnread(queued, target, {
               throwPoolExhausted: true,
               timeoutMs: 50,
            }),
         ).rejects.toBeInstanceOf(ConnectionPoolExhaustedError);
      } finally {
         held.release();
         await member.close();
      }
   });

   it("reads a check that timed out during its own login as unread, not a full pool", async () => {
      const broker = new SessionBroker(() => ({
         queryPoolSize: 5,
         buildPoolSize: 2,
         total: 64,
         waitMs: 60_000,
         queueMax: 100,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      // The database accepts the login and never finishes it.
      // The connection's catalog connection, which its catalog reads take.
      const member = broker.register<object>({
         role: "catalog",
         groupKey: "g",
         connectionName: "pg",
         reuse: true,
         driver: {
            open: () => new Promise<never>(() => undefined),
            reset: async () => undefined,
            lend: async () => undefined,
            cancel: async () => undefined,
            close: () => undefined,
            broken: () => false,
            isRefusal: () => false,
         },
      });
      const slow = async () =>
         ({
            dialectName: "postgres",
            runSQL: async () => {
               await member.acquire("metadata", "container");
               return { rows: [] };
            },
         }) as never;
      try {
         expect(
            await readTargetContainerOrUnread(slow, target, {
               throwPoolExhausted: true,
               timeoutMs: 50,
            }),
         ).toEqual({ unread: true });
      } finally {
         void member.close();
      }
   });
});

describe("readTargetContainerOrUnread", () => {
   it("answers unread at its timeout, and the read stays counted as work until it settles", async () => {
      const before = backgroundWorkInFlight();
      let fail!: (err: Error) => void;
      const connection = () =>
         new Promise<TargetContainerConnection>((_, reject) => (fail = reject));
      const reading = await readTargetContainerOrUnread(
         connection,
         {
            connectionName: "warehouse",
            container: { kind: "schema", name: "analytics" },
         } as unknown as Parameters<typeof readTargetContainerOrUnread>[1],
         { timeoutMs: 1 },
      );
      expect(reading).toEqual({ unread: true });
      expect(backgroundWorkInFlight()).toBe(before + 1);
      fail(new Error("gone"));
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(backgroundWorkInFlight()).toBe(before);
   });
});
