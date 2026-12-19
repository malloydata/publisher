// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A catalog read that times out while it still waits for a session of this
 * server's own (the session broker's) waited on a session, not on the
 * database: transient, so a refresh keeps the stored tables over it. One
 * that times out on the database itself, a session in hand, is not.
 */
import { describe, expect, it } from "bun:test";
import { readTableColumns } from "./database_column_read";
import { SessionBroker } from "../../sessions/broker";
import { currentSessionScope } from "../../sessions/scope";

/** A broker member on a database whose one session is taken. */
async function fullMember() {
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
      connectionName: "warehouse",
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
   return { member, held };
}

const table = {
   key: "t",
   connectionName: "warehouse",
   tableName: "public.deals",
};

describe("a catalog read that times out", () => {
   it("is transient while it waits for a session of this server's own", async () => {
      const { member, held } = await fullMember();
      const observed = await readTableColumns({
         tables: [table],
         connection: async () =>
            ({
               dialectName: "postgres",
               // Asks the broker for a session, as a brokered connection does.
               runSQL: async () => {
                  await member.acquire("metadata", "bind");
                  return { rows: [] };
               },
            }) as never,
         timeoutMs: 50,
      });
      expect(observed.get("t")).toMatchObject({
         unread: "timed_out",
         transient: true,
      });
      // The deadline took the read out of the queue: it waits no longer.
      expect(member.waiting()).toBe(0);
      held.release();
      await member.close();
   });

   it("is not transient when the database itself was slow", async () => {
      let lane: string | undefined;
      const observed = (
         await readTableColumns({
            tables: [table],
            connection: async () =>
               ({
                  dialectName: "postgres",
                  runSQL: () => {
                     lane = currentSessionScope()?.lane;
                     return new Promise<never>(() => {});
                  },
               }) as never,
            timeoutMs: 50,
         })
      ).get("t");
      expect(observed).toMatchObject({ unread: "timed_out" });
      expect(observed).not.toHaveProperty("transient");
      // A catalog read goes in the metadata lane.
      expect(lane).toBe("metadata");
   });

   it("is a timeout, not a failed query, when the database cancelled it for its statement timeout", async () => {
      const observed = await readTableColumns({
         tables: [table],
         connection: async () =>
            ({
               dialectName: "postgres",
               runSQL: async () => {
                  throw Object.assign(
                     new Error("canceling statement due to statement timeout"),
                     { code: "57014" },
                  );
               },
            }) as never,
         timeoutMs: 5_000,
      });
      // So the upstream read does not try again with a spent budget.
      expect(observed.get("t")).toMatchObject({ unread: "timed_out" });
   });

   it("is transient for a batch never sent because the shared deadline passed", async () => {
      const observed = await readTableColumns({
         tables: [table],
         connection: async () =>
            ({
               dialectName: "postgres",
               runSQL: async () => ({ rows: [] }),
            }) as never,
         timeoutMs: 5_000,
         deadline: Date.now() - 1,
      });
      expect(observed.get("t")).toMatchObject({
         unread: "timed_out",
         transient: true,
      });
   });
});
