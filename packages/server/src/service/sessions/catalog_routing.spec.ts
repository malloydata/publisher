// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Catalog routing without a database (docs/database-sessions.md §4): a
 * Postgres connection's facade over a broker with a stand-in driver, its
 * `query` and `build` pools held full, and each Route site's read run
 * through it under a build's scope. Each completes at once on the catalog
 * connection; routed to a user pool it would wait out its wait instead.
 */

import { describe, expect, it } from "bun:test";
import { getSchemasForConnection } from "../connections/db_utils";
import { capturedNativeSchema } from "../materialization/run/database_native_types";
import { readTableColumns } from "../materialization/run/database_column_read";
import { readUpstreamSchemas } from "../materialization/run/upstream_schema_read";
import {
   type BrokerLimits,
   type BrokerMember,
   SessionBroker,
   type SessionDriver,
} from "./broker";
import { BrokeredPgPool, type PgSession } from "./postgres_sessions";
import { withSessionScope } from "./scope";

const limits = (): BrokerLimits => ({
   queryPoolSize: 1,
   buildPoolSize: 1,
   total: 64,
   waitMs: 1_500,
   // None may wait: a read that reached a full user pool is refused at once,
   // so a read that answers was routed, with no clock to race.
   queueMax: 0,
   idleMs: 10_000,
   maxLifetimeMs: 0,
   loginsPerSecond: 1_000,
   loginBurst: 1_000,
   breaker: true,
});

/** A stand-in Postgres: every statement answers no rows, recorded by role. */
function harness() {
   const seen: { role: string; sql: string }[] = [];
   const driver = (role: string): SessionDriver<PgSession> => ({
      open: async () =>
         ({
            client: {
               query: async (sql: unknown) => {
                  seen.push({ role, sql: String(sql) });
                  return { rows: [] };
               },
            },
            broken: false,
            closed: false,
         }) as unknown as PgSession,
      reset: async () => undefined,
      lend: async (session) => {
         session.laneSettings = "SET application_name = 'spec'";
      },
      cancel: async () => undefined,
      close: () => undefined,
      broken: () => false,
      isRefusal: () => false,
   });
   const broker = new SessionBroker(limits);
   const member = (role: "user" | "catalog"): BrokerMember<PgSession> =>
      broker.register<PgSession>({
         groupKey: "g",
         connectionName: "pg_routed",
         environment: "e",
         role,
         reuse: true,
         driver: driver(role),
      });
   const user = member("user");
   const catalog = member("catalog");
   const pool = new BrokeredPgPool(user, undefined, catalog);
   /** The connection's two pools, held full. */
   const fill = async () => [
      await user.acquire("query", "q"),
      await withSessionScope({ lane: "build" }, () =>
         user.acquire("build", "b"),
      ),
   ];
   const connection = {
      name: "pg_routed",
      dialectName: "postgres",
      runSQL: async (sql: string) => {
         const result = (await pool.query(sql)) as { rows: unknown[] };
         return { rows: result.rows ?? [] };
      },
   };
   const close = async () => {
      await user.close();
      await catalog.close();
   };
   return { seen, pool, fill, connection, close };
}

/** `fn` under a build's scope, as a build's catalog reads run. */
const inBuild = <T>(fn: () => Promise<T>) =>
   withSessionScope({ lane: "build", path: "build" }, fn);

/**
 * `fn`, which must not have queued: with `queueMax` 0, one that reached a
 * full user pool is refused at once rather than answered.
 */
function promptly<T>(fn: () => Promise<T>): Promise<T> {
   return fn();
}

describe("catalog routing over a stand-in Postgres (e)", () => {
   it("sends a metadata-lane statement to the catalog connection while both user pools are full", async () => {
      const h = harness();
      const held = await h.fill();
      await promptly(() =>
         withSessionScope({ lane: "metadata", path: "schema" }, () =>
            h.pool.query("SELECT 1"),
         ),
      );
      expect(h.seen.at(-1)).toEqual({ role: "catalog", sql: "SELECT 1" });
      for (const l of held) l.release();
      await h.close();
   });

   it("sends getClient()'s explicit catalog read to the catalog connection under a build's scope", async () => {
      const h = harness();
      const held = await h.fill();
      const client = await promptly(() =>
         inBuild(() => h.pool.connect("metadata", "schema")),
      );
      await client.query("SELECT 2");
      client.release();
      expect(h.seen.at(-1)).toEqual({ role: "catalog", sql: "SELECT 2" });
      for (const l of held) l.release();
      await h.close();
   });

   it("routes a bind's column read", async () => {
      const h = harness();
      const held = await h.fill();
      await promptly(() =>
         inBuild(() =>
            readTableColumns({
               tables: [
                  {
                     key: "t",
                     connectionName: "pg_routed",
                     tableName: "public.deals",
                  },
               ],
               connection: async () => h.connection as never,
               timeoutMs: 5_000,
            }),
         ),
      );
      expect(h.seen.some((s) => s.role === "catalog")).toBe(true);
      expect(h.seen.some((s) => s.role === "user")).toBe(false);
      for (const l of held) l.release();
      await h.close();
   });

   it("routes an upstream table's schema read", async () => {
      const h = harness();
      const held = await h.fill();
      await promptly(() =>
         inBuild(() =>
            readUpstreamSchemas({
               tables: [{ connectionName: "pg_routed", table: "public.deals" }],
               connection: async () => h.connection as never,
               refresh: true,
               timeoutMs: 5_000,
            }),
         ),
      );
      expect(h.seen.some((s) => s.role === "catalog")).toBe(true);
      expect(h.seen.some((s) => s.role === "user")).toBe(false);
      for (const l of held) l.release();
      await h.close();
   });

   it("routes the native-type capture after a build", async () => {
      const h = harness();
      const held = await h.fill();
      await promptly(() =>
         inBuild(() =>
            capturedNativeSchema({
               run: (sql) => h.connection.runSQL(sql),
               physicalTableName: "public.built",
               dialect: "postgres",
               sourceName: "s",
            }),
         ),
      );
      expect(h.seen.map((s) => s.role)).toEqual(["catalog"]);
      for (const l of held) l.release();
      await h.close();
   });

   it("routes a schema search", async () => {
      const h = harness();
      const held = await h.fill();
      await promptly(() =>
         inBuild(() =>
            getSchemasForConnection(
               {
                  name: "pg_routed",
                  type: "postgres",
                  postgresConnection: { host: "h" },
               } as never,
               h.connection as never,
            ),
         ),
      );
      expect(h.seen.some((s) => s.role === "catalog")).toBe(true);
      expect(h.seen.some((s) => s.role === "user")).toBe(false);
      for (const l of held) l.release();
      await h.close();
   });
});
