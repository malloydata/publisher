// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The per-connection pools as SQL Server meets them (docs/database-sessions.md
 * §3, §8): its sessions under the broker with SQL Server's own driver, and
 * its catalog reads routed by `BrokeredSqlServerPool` to its catalog
 * connection. SQL Server has no federated build, so no DuckDB attach here.
 */
import { describe, expect, it } from "bun:test";
import { EventEmitter } from "node:events";
import type { Request as TdsRequest } from "tedious";
import { ConnectionPoolExhaustedError } from "../../errors";
import { type BrokerLimits, SessionBroker } from "./broker";
import { sessionBroker } from "./instance";
import { withSessionScope } from "./scope";
import {
   BrokeredSqlServerPool,
   sqlserverSessionDriver,
   type SqlServerSession,
   type TdsConnection,
} from "./sqlserver_sessions";

/** A tedious connection that answers every batch at once. */
class FakeTds extends EventEmitter implements TdsConnection {
   config = { options: { requestTimeout: 600_000 as number | undefined } };
   closed = false;
   hasError = false;
   batches: string[] = [];
   execSqlBatch(request: TdsRequest): void {
      const r = request as unknown as {
         sqlTextOrProcedure: string;
         callback: (err?: Error, rowCount?: number, rows?: unknown[]) => void;
      };
      this.batches.push(r.sqlTextOrProcedure);
      setImmediate(() => r.callback(undefined, 0, []));
   }
   reset(callback: (err?: Error | null) => void): void {
      setImmediate(() => callback(null));
   }
   cancel(): boolean {
      return false;
   }
   close(): void {
      if (this.closed) return;
      this.closed = true;
      this.emit("end");
   }
}

function limits(overrides: Partial<BrokerLimits> = {}): () => BrokerLimits {
   const l: BrokerLimits = {
      queryPoolSize: 2,
      buildPoolSize: 2,
      total: 64,
      waitMs: 40,
      queueMax: 100,
      idleMs: 10_000,
      maxLifetimeMs: 0,
      loginsPerSecond: 1_000,
      loginBurst: 1_000,
      breaker: true,
      ...overrides,
   };
   return () => l;
}

const tick = (ms = 5) => new Promise((r) => setTimeout(r, ms));

/** A connection test's refusal for lack of connections (Azure SQL's 10928). */
async function refusedLogin(
   observe: (c: TdsConnection) => void,
): Promise<TdsConnection> {
   const c = new FakeTds();
   observe(c);
   c.emit("errorMessage", { number: 10928 });
   throw Object.assign(new Error("Login failed."), { code: "ELOGIN" });
}

function sqlserverMember(
   broker: SessionBroker,
   name: string,
   options: {
      group?: string;
      role?: "user" | "catalog";
      refuse?: () => boolean;
   } = {},
) {
   return broker.register<SqlServerSession>({
      groupKey: options.group ?? `g-${name}`,
      connectionName: name,
      ...(options.role ? { role: options.role } : {}),
      reuse: true,
      driver: sqlserverSessionDriver({
         requestTimeoutMs: 600_000,
         connect: async (observe) => {
            if (options.refuse?.()) return refusedLogin(observe);
            const c = new FakeTds();
            observe(c);
            return c;
         },
      }),
   });
}

const build = <T>(fn: () => Promise<T>) =>
   withSessionScope({ lane: "build", path: "build" }, fn);

describe("SQL Server's per-connection pools (l)", () => {
   it("never delays one connection's query behind another's full query pool (a)", async () => {
      const broker = new SessionBroker(limits({ waitMs: 2_000 }));
      const a = sqlserverMember(broker, "a");
      const b = sqlserverMember(broker, "b");
      const full = [
         await a.acquire("query", "q"),
         await a.acquire("query", "q"),
      ];
      const started = performance.now();
      const lb = await b.acquire("query", "q");
      expect(performance.now() - started).toBeLessThan(500);
      for (const l of [lb, ...full]) l.release();
      await a.close();
      await b.close();
   });

   it("never delays a query behind the connection's full build pool (b)", async () => {
      const broker = new SessionBroker(limits({ waitMs: 2_000 }));
      const m = sqlserverMember(broker, "m");
      const builds = [
         await build(() => m.acquire("build", "b")),
         await build(() => m.acquire("build", "b")),
      ];
      const started = performance.now();
      const q = await m.acquire("query", "q");
      expect(performance.now() - started).toBeLessThan(500);
      for (const l of [q, ...builds]) l.release();
      await m.close();
   });

   it("trips one connection's breaker on a refused login and leaves another unchanged (c)", async () => {
      let refuse = false;
      const broker = new SessionBroker(limits(), "throw", undefined, {
         breakerCooldownMs: 10_000,
      });
      const a = sqlserverMember(broker, "a", { refuse: () => refuse });
      const b = sqlserverMember(broker, "b");
      const held = await a.acquire("query", "q");
      refuse = true;
      await a.acquire("query", "q").catch(() => undefined);
      refuse = false;
      const status = broker.connectionStatus();
      expect(status.find((c) => c.connection === "a")?.sessions.breaker).toBe(
         "open",
      );
      expect(status.find((c) => c.connection === "b")?.sessions).toMatchObject({
         breaker: "closed",
         query: { sizeEffective: 2 },
      });
      const lb = await Promise.all([
         b.acquire("query", "q"),
         b.acquire("query", "q"),
      ]);
      for (const l of [held, ...lb]) l.release();
      await a.close();
      await b.close();
   });

   it("never lends past a pool's size (d)", async () => {
      const broker = new SessionBroker(limits());
      const m = sqlserverMember(broker, "m");
      const held = [
         await m.acquire("query", "q"),
         await m.acquire("query", "q"),
      ];
      const third = await m.acquire("query", "q").catch((e) => e);
      expect((third as ConnectionPoolExhaustedError).pool).toMatchObject({
         cap: 2,
         cause: "cap",
      });
      const builds = [
         await build(() => m.acquire("build", "b")),
         await build(() => m.acquire("build", "b")),
      ];
      const thirdBuild = await build(() => m.acquire("build", "b")).catch(
         (e) => e,
      );
      expect(thirdBuild).toBeInstanceOf(ConnectionPoolExhaustedError);
      for (const l of [...held, ...builds]) l.release();
      await m.close();
   });

   it("keeps the pools across an edit that keeps the group, and opens full ones for an edit that changes it (g)", async () => {
      const broker = new SessionBroker(limits({ waitMs: 2_000 }));
      const old = sqlserverMember(broker, "m", { group: "before" });
      const busy = [
         await old.acquire("query", "q"),
         await old.acquire("query", "q"),
      ];
      // Same group: the pools are shared, so the edit adds no session.
      const same = sqlserverMember(broker, "m", { group: "before" });
      const none = await same.acquire("query", "q").catch((e) => e);
      expect(none).toBeInstanceOf(ConnectionPoolExhaustedError);
      await same.close();
      // A new group: full pools at once while the old drains, uncancelled.
      const next = sqlserverMember(broker, "m", { group: "after" });
      const closing = old.close();
      const started = performance.now();
      const fresh = [
         await next.acquire("query", "q"),
         await next.acquire("query", "q"),
      ];
      expect(performance.now() - started).toBeLessThan(500);
      expect(broker.connectionStatus()[0].sessions.query.inUse).toBe(4);
      expect(busy.every((l) => !l.cancelled)).toBe(true);
      for (const l of busy) l.release();
      await closing;
      await tick();
      expect(broker.connectionStatus()[0].sessions.query.inUse).toBe(2);
      for (const l of fresh) l.release();
      await next.close();
   });
});

describe("SQL Server's catalog connection (l, e)", () => {
   it("serves a catalog read while the connection's query and build pools are full", async () => {
      const made: FakeTds[] = [];
      const pool = new BrokeredSqlServerPool({
         connectionName: "mssql_catalog_route",
         environment: "env_catalog_route",
         config: { server: "catalogroute.example.com", database: "d" },
         connect: async (observe) => {
            const c = new FakeTds();
            observe(c);
            made.push(c);
            return c;
         },
      });
      const acquire = (
         pool as unknown as {
            acquire: (r: unknown) => Promise<TdsConnection>;
         }
      ).acquire.bind(pool);
      try {
         // The defaults: query 4, build 2.
         const queries = await Promise.all(
            [1, 2, 3, 4].map(() => acquire(undefined)),
         );
         const builds = await build(() =>
            Promise.all([acquire(undefined), acquire(undefined)]),
         );
         const started = performance.now();
         const read = await withSessionScope(
            { lane: "metadata", path: "schema" },
            () => acquire(undefined),
         );
         expect(performance.now() - started).toBeLessThan(500);
         const entry = sessionBroker()
            .connectionStatus()
            .find((c) => c.connection === "mssql_catalog_route");
         expect(entry?.sessions).toMatchObject({
            query: { inUse: 4 },
            build: { inUse: 2 },
            catalog: { query: { inUse: 1 } },
         });
         for (const c of [...queries, ...builds, read]) pool.release(c);
      } finally {
         await pool.retire();
      }
   });
});
