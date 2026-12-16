// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import * as metrics from "./metrics";
import { logger } from "../../logger";
import {
   ConnectionPoolExhaustedError,
   SessionLoginTimeoutError,
   databaseBusyMarker,
   internalErrorToHttpError,
} from "../../errors";
import { isTransientDatabaseMessage } from "../../transient_database_errors";
import {
   brokerRefusalFields,
   classifyBuildError,
} from "../materialization/run/build_failure_class";
import {
   type BrokerLimits,
   NestedSessionLeaseError,
   SessionBroker,
   SessionRoundTripTimeout,
   SessionsCapTooSmallError,
   type SessionDriver,
} from "./broker";
import { laneAdmits, laneLimits, probeAdmits } from "./lanes";
import { type Lane, withSessionScope } from "./scope";
import { withCancelRecord } from "../statement_cancel";

interface FakeSession {
   id: number;
   broken: boolean;
   closed: boolean;
   lanes: Lane[];
   resets: number;
}

/** A driver whose sessions are counters: what was opened, reset, lent, cancelled, closed. */
function fakeDriver(
   options: { refuse?: () => boolean; failOpen?: () => boolean } = {},
) {
   let next = 0;
   const opened: FakeSession[] = [];
   const cancelled: number[] = [];
   const driver: SessionDriver<FakeSession> = {
      async open() {
         if (options.refuse?.()) {
            throw Object.assign(new Error("sorry, too many clients already"), {
               code: "53300",
            });
         }
         if (options.failOpen?.())
            throw new Error("password authentication failed");
         const s: FakeSession = {
            id: ++next,
            broken: false,
            closed: false,
            lanes: [],
            resets: 0,
         };
         opened.push(s);
         return s;
      },
      async reset(s) {
         s.resets++;
      },
      async lend(s, lane) {
         s.lanes.push(lane);
      },
      async cancel(s) {
         cancelled.push(s.id);
      },
      close(s) {
         s.closed = true;
      },
      broken: (s) => s.broken || s.closed,
      isRefusal: (e) => (e as { code?: string }).code === "53300",
   };
   return {
      driver,
      opened,
      cancelled,
      open: () => opened.filter((s) => !s.closed).length,
   };
}

function limits(overrides: Partial<BrokerLimits> = {}): () => BrokerLimits {
   const l: BrokerLimits = {
      perDatabase: 5,
      total: 64,
      waitMs: 2_000,
      queueMax: 100,
      idleMs: 10_000,
      maxLifetimeMs: 0,
      loginsPerSecond: 1_000,
      loginBurst: 1_000,
      statementsPerDatabase: undefined,
      breaker: true,
      ...overrides,
   };
   return () => l;
}

const tick = () => new Promise((r) => setTimeout(r, 5));

function member(
   broker: SessionBroker,
   driver: SessionDriver<FakeSession>,
   extra: {
      db?: string;
      group?: string;
      name?: string;
      sessionLimit?: number;
      reuse?: boolean;
      probe?: boolean;
   } = {},
) {
   return broker.register<FakeSession>({
      ...(extra.probe ? { probe: true as const } : {}),
      databaseKey: extra.db ?? "db1",
      groupKey: extra.group ?? "g1",
      connectionName: extra.name ?? "pg",
      reuse: extra.reuse ?? true,
      // reuse: false here stands for a transaction-mode pooler.
      ...(extra.reuse === false ? { loginRateExempt: true } : {}),
      driver,
      ...(extra.sessionLimit !== undefined
         ? { sessionLimit: extra.sessionLimit }
         : {}),
   });
}

describe("lane limits", () => {
   it("follows the decided rule", () => {
      expect(laneLimits(5)).toEqual({
         floor: { query: 3, metadata: 1, build: 0 },
         ceiling: { query: 4, metadata: 2, build: 1 },
      });
      expect(laneLimits(10)).toEqual({
         floor: { query: 5, metadata: 1, build: 0 },
         ceiling: { query: 9, metadata: 4, build: 3 },
      });
      expect(laneLimits(2)).toEqual({
         floor: { query: 0, metadata: 0, build: 0 },
         ceiling: { query: 2, metadata: 2, build: 1 },
      });
   });

   it("keeps other lanes' floors free", () => {
      // Cap 5, metadata at its ceiling of 2: a third waits.
      expect(
         laneAdmits("metadata", 1, 5, { query: 0, metadata: 2, build: 0 }),
      ).toBe(false);
      // Query may take 4, never the metadata floor.
      expect(
         laneAdmits("query", 1, 5, { query: 3, metadata: 0, build: 0 }),
      ).toBe(true);
      expect(
         laneAdmits("query", 1, 5, { query: 4, metadata: 0, build: 0 }),
      ).toBe(false);
   });
});

describe("SessionBroker", () => {
   it("reuses a session, resetting it between callers", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits()), f.driver);
      for (let i = 0; i < 3; i++) {
         const lease = await m.acquire("query", "q");
         lease.release();
         await tick();
      }
      expect(f.opened).toHaveLength(1);
      expect(f.opened[0].resets).toBe(3);
      expect(f.opened[0].lanes).toEqual(["query", "query", "query"]);
      m.close();
   });

   it("never opens more than the cap, and serves a waiter when a session comes back", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits({ perDatabase: 2 })), f.driver);
      const a = await m.acquire("query", "q");
      const b = await m.acquire("query", "q");
      let third = false;
      const c = m.acquire("query", "q").then((l) => {
         third = true;
         return l;
      });
      await tick();
      expect(third).toBe(false);
      expect(f.opened).toHaveLength(2);
      a.release();
      (await c).release();
      b.release();
      expect(f.opened).toHaveLength(2);
      m.close();
   });

   it("answers CONNECTION_POOL_EXHAUSTED with its detail once the wait passes", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ perDatabase: 1, waitMs: 50 })),
         f.driver,
      );
      const held = await m.acquire("query", "q");
      const err = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(err.pool).toMatchObject({
         connection: "pg",
         lane: "query",
         cap: 1,
         inUse: 1,
         cause: "cap",
      });
      expect(err.pool!.waitedMs).toBeGreaterThanOrEqual(40);
      expect(err.message).toContain("has no free database session");
      held.release();
      m.close();
   });

   it("refuses at once past the queue's bound", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ perDatabase: 1, queueMax: 1 })),
         f.driver,
      );
      const held = await m.acquire("query", "q");
      const waiting = m.acquire("query", "q");
      const err = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(err.pool?.cause).toBe("queue_full");
      held.release();
      (await waiting).release();
      m.close();
   });

   it("runs at most two catalog statements at once, and queries alongside them", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ perDatabase: 10 })),
         f.driver,
      );
      const meta = await Promise.all([
         m.acquire("metadata", "c"),
         m.acquire("metadata", "c"),
      ]);
      let third = false;
      const queued = m.acquire("metadata", "c").then((l) => {
         third = true;
         return l;
      });
      // Queries proceed while the metadata lane is saturated.
      const queries = await Promise.all(
         Array.from({ length: 5 }, () => m.acquire("query", "q")),
      );
      await tick();
      expect(third).toBe(false);
      meta[0].release();
      (await queued).release();
      meta[1].release();
      for (const q of queries) q.release();
      m.close();
   });

   it("shares one cap between two connections to one database; the lowest sessionLimit wins", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 30 }));
      const a = member(broker, f.driver, { name: "a" });
      const b = member(broker, f.driver, {
         name: "b",
         group: "g2",
         sessionLimit: 2,
      });
      const la = await a.acquire("query", "q");
      const lb = await b.acquire("query", "q");
      const err = await a.acquire("query", "q").catch((e) => e);
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(broker.status()).toEqual([
         expect.objectContaining({
            connections: [{ connection: "a" }, { connection: "b" }],
            open: 2,
            inUse: 2,
            cap: 2,
            capEffective: 2,
            breaker: "closed",
         }),
      ]);
      la.release();
      lb.release();
      a.close();
      b.close();
   });

   it("closes another group's idle session to make room", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 1 }));
      const a = member(broker, f.driver, { group: "ga" });
      const b = member(broker, f.driver, { group: "gb" });
      (await a.acquire("query", "q")).release();
      await tick();
      const lb = await b.acquire("query", "q");
      expect(f.opened).toHaveLength(2);
      expect(f.opened[0].closed).toBe(true);
      lb.release();
      a.close();
      b.close();
   });

   it("waits for a token at a tiny login rate rather than spinning", async () => {
      let logins = 0;
      const f = fakeDriver({
         failOpen: () => {
            logins += 1;
            return false;
         },
      });
      const m = member(
         new SessionBroker(
            limits({
               loginsPerSecond: 0.0000001,
               loginBurst: 1,
               idleMs: 0,
               waitMs: 50,
            }),
         ),
         f.driver,
      );
      (await m.acquire("query", "q")).release();
      const timers = spyOn(globalThis, "setTimeout");
      try {
         // The next token is years away: the caller waits out its deadline,
         // and no login is tried meanwhile.
         const err = await m.acquire("query", "q").catch((e) => e);
         expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
         expect(logins).toBe(1);
         // No timer past what the runtime keeps, which would fire at once.
         const delays = timers.mock.calls.map(([, ms]) => Number(ms ?? 0));
         expect(Math.max(...delays)).toBeLessThanOrEqual(2_147_483_647);
         // The wait for the next token, set at the bound, not spinning.
         expect(delays).toContain(2_147_483_647);
      } finally {
         timers.mockRestore();
      }
      await m.close();
   });

   it("takes a login token for a connection test's fresh login", async () => {
      let logins = 0;
      const f = fakeDriver({
         failOpen: () => {
            logins += 1;
            return false;
         },
      });
      const broker = new SessionBroker(
         limits({ loginsPerSecond: 0.001, loginBurst: 1, waitMs: 50 }),
      );
      // A probe: never reused, but not behind a pooler.
      const probe = broker.register<FakeSession>({
         databaseKey: "db1",
         groupKey: "probe:1",
         connectionName: "pg",
         reuse: false,
         driver: f.driver,
      });
      (await probe.acquire("query", "q")).release();
      const second = await probe.acquire("query", "q").catch((e) => e);
      expect((second as ConnectionPoolExhaustedError).pool?.cause).toBe(
         "login_rate",
      );
      expect(logins).toBe(1);
      await probe.close();
   });

   it("keeps a caller waiting, not refused as breaker, in the back-off with the breaker off", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 2_000, breaker: false }),
         "throw",
         undefined,
         { refusedLoginBackoffMs: 100 },
      );
      const a = member(broker, f.driver, { group: "a" });
      const b = member(broker, f.driver, { group: "b" });
      const c = member(broker, f.driver, { group: "c" });
      // The build lane's one session, held.
      const building = await withSessionScope({ lane: "build" }, () =>
         a.acquire("build", "b"),
      );
      // A refused login starts the back-off.
      refuse = true;
      const refused = b.acquire("query", "q").catch(() => undefined);
      await tick();
      refuse = false;
      // Another build waits for the lane rather than failing at once.
      const waiting = withSessionScope({ lane: "build" }, () =>
         c.acquire("build", "b"),
      );
      await tick();
      building.release();
      const lease = await waiting;
      lease.release();
      (await refused)?.release();
      await a.close();
      await b.close();
      await c.close();
   });

   it("spends a token per login, refused ones included", async () => {
      let attempts = 0;
      const f = fakeDriver({
         failOpen: () => {
            attempts += 1;
            return true;
         },
      });
      const m = member(
         new SessionBroker(
            limits({ loginsPerSecond: 20, loginBurst: 2, perDatabase: 10 }),
         ),
         f.driver,
      );
      const started = performance.now();
      const results = await Promise.all(
         Array.from({ length: 4 }, () =>
            m.acquire("query", "q").catch((e) => e),
         ),
      );
      // Two from the burst at once, two more at 20 a second: at least ~100 ms.
      expect(performance.now() - started).toBeGreaterThanOrEqual(80);
      // Every one reached the database and failed there, none in the queue.
      expect(attempts).toBe(4);
      for (const r of results) {
         expect((r as Error).message).toBe("password authentication failed");
      }
      m.close();
   });

   it("lowers the cap on a refused login and raises it as logins succeed", async () => {
      let refuse = false;
      let clock = 0;
      const f = fakeDriver({ refuse: () => refuse });
      // A clock the test moves: the cool-down's timers (10 s) never fire, so
      // only a login that succeeds can raise the cap.
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 30 }),
         "throw",
         () => clock,
         { breakerCooldownMs: 10_000 },
      );
      const m = member(broker, f.driver);
      const held = await Promise.all([
         m.acquire("query", "q"),
         m.acquire("query", "q"),
         m.acquire("query", "q"),
      ]);
      refuse = true;
      // Refused: the caller waits out its deadline instead of failing with
      // the database's refusal, and is told the breaker held it.
      const err = await m.acquire("query", "q").catch((e) => e);
      expect((err as ConnectionPoolExhaustedError).pool?.cause).toBe("breaker");
      // Three open: the cap drops to two.
      expect(broker.status()[0]).toMatchObject({
         capEffective: 2,
         breaker: "open",
      });
      refuse = false;
      for (const l of held) l.release();
      await tick();
      // Two kept, one closed as over the cap.
      expect(f.open()).toBe(2);
      // Past the cool-down's hold, with the idle sessions broken, a caller
      // logs in; the login succeeds and raises the cap by one.
      clock += 10_001;
      for (const idle of f.opened) idle.broken = true;
      const fresh = await m.acquire("query", "q");
      expect(broker.status()[0]).toMatchObject({
         capEffective: 3,
         breaker: "open",
      });
      fresh.release();
      m.close();
   });

   it("cancels a statement on abort and destroys its session", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits()), f.driver);
      const controller = new AbortController();
      const lease = await withSessionScope({ signal: controller.signal }, () =>
         m.acquire("query", "q"),
      );
      controller.abort();
      await tick();
      expect(f.cancelled).toEqual([lease.session.id]);
      expect(lease.cancelled).toBe(true);
      lease.release();
      expect(lease.session.closed).toBe(true);
      const next = await m.acquire("query", "q");
      expect(next.session.id).not.toBe(lease.session.id);
      next.release();
      m.close();
   });

   it("marks its query's cancel record when it cancels a statement on abort", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits()), f.driver);
      const controller = new AbortController();
      const { record, lease } = await withCancelRecord(async (record) => ({
         record,
         lease: await withSessionScope({ signal: controller.signal }, () =>
            m.acquire("query", "q"),
         ),
      }));
      expect(record.interruptedAtDriver).toBe(false);
      // The abort is dispatched outside the query's context, as the timer
      // and the response's close are.
      controller.abort();
      await tick();
      expect(record.interruptedAtDriver).toBe(true);
      lease.release();
      m.close();
   });

   it("keeps a session a statement error left usable, and destroys a broken one", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits()), f.driver);
      const first = await m.acquire("query", "q");
      first.release(false);
      await tick();
      const again = await m.acquire("query", "q");
      expect(again.session.id).toBe(first.session.id);
      again.session.broken = true;
      again.release();
      const third = await m.acquire("query", "q");
      expect(third.session.id).not.toBe(first.session.id);
      // Not only set aside: closed on the database.
      expect(f.opened.find((o) => o.id === first.session.id)?.closed).toBe(
         true,
      );
      third.release();
      m.close();
   });

   it("throws when a holder asks for a second lease", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits()), f.driver);
      const err = await m
         .withLease("metadata", "lock", () => m.acquire("query", "q"))
         .catch((e) => e);
      expect(err).toBeInstanceOf(NestedSessionLeaseError);
      m.close();
   });

   it("closes an idle session after idleMs", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits({ idleMs: 20 })), f.driver);
      (await m.acquire("query", "q")).release();
      await tick();
      expect(f.open()).toBe(1);
      await new Promise((r) => setTimeout(r, 40));
      expect(f.open()).toBe(0);
      m.close();
   });

   it("closes a session past its lifetime at its return", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ maxLifetimeMs: 10 })),
         f.driver,
      );
      const lease = await m.acquire("query", "q");
      await new Promise((r) => setTimeout(r, 20));
      lease.release();
      await tick();
      expect(f.open()).toBe(0);
      m.close();
   });

   it("closes as many idle sessions as a login is over a lowered cap", async () => {
      const f = fakeDriver();
      let pending = 0;
      const slow: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () => {
            pending += 1;
            return new Promise<never>(() => undefined);
         },
      };
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const a = member(broker, f.driver, { group: "a" });
      const b = member(broker, slow, { group: "b" });
      // Three idle sessions of one group, two logins of another under way.
      const held = await Promise.all(
         [1, 2, 3].map(() => a.acquire("query", "q")),
      );
      for (const l of held) l.release();
      await tick();
      const waiting = [b.acquire("query", "q"), b.acquire("query", "q")].map(
         (p) => p.catch(() => undefined),
      );
      await tick();
      // A connection with a sessionLimit of 4 lowers the cap to 4: open and
      // logging in, five already.
      const limited = member(broker, f.driver, {
         group: "a",
         name: "pg_limited",
         sessionLimit: 4,
      });
      const third = b.acquire("query", "q").catch(() => undefined);
      await tick();
      // The third login runs only by closing two idle sessions: open and
      // logging in, back within the cap of 4.
      expect(pending).toBe(3);
      expect(f.open() + pending).toBeLessThanOrEqual(4);
      await Promise.all([...waiting, third]);
      await limited.close();
      await a.close();
      await b.close();
   });

   it("stops reporting a refused attach once the cap has room for it", async () => {
      let cap = 5;
      const f = fakeDriver();
      const broker = new SessionBroker(() => ({
         ...limits({ waitMs: 50 })(),
         perDatabase: cap,
      }));
      const attachOf = (name: string) =>
         broker.register<FakeSession>({
            databaseKey: "db1",
            groupKey: "duckdb-attach",
            connectionName: name,
            reuse: false,
            driver: f.driver,
            longLivedAttach: true,
         });
      const first = attachOf("duck1");
      const release = await first.reserve("query", 1, "attach");
      await attachOf("duck2")
         .reserve("query", 1, "attach")
         .catch(() => undefined);
      expect(broker.status()[0].findings).toHaveLength(1);
      // Raised to 7: two attaches fit above the floor.
      cap = 7;
      expect(broker.status()[0].findings ?? []).toEqual([]);
      release();
      await first.close();
   });

   it("forgets a database whose last member left while its login failed", async () => {
      const f = fakeDriver();
      let fail: (e: Error) => void = () => undefined;
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () => new Promise<never>((_, reject) => (fail = reject)),
      };
      const broker = new SessionBroker(limits({ waitMs: 1_000 }));
      const m = member(broker, driver, { db: "db_gone" });
      const pending = m.acquire("query", "q").catch(() => undefined);
      await tick();
      await m.close();
      fail(new Error("connect ECONNREFUSED"));
      await pending;
      await tick();
      expect(broker.status()).toEqual([]);
   });

   it("refuses a caller sent back to a full queue, as on arrival", async () => {
      const f = fakeDriver();
      let failReset: () => void = () => undefined;
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         reset: () =>
            new Promise<void>((_, reject) => {
               failReset = () => reject(new Error("reset failed"));
            }),
      };
      const broker = new SessionBroker(
         limits({ perDatabase: 1, queueMax: 0, waitMs: 2_000 }),
      );
      const m = member(broker, driver);
      const first = await m.acquire("query", "q");
      first.release();
      // It claims the session being reset; the reset fails and sends it back.
      const second = m.acquire("query", "q").catch((e) => e);
      await tick();
      const started = performance.now();
      failReset();
      const err = (await second) as ConnectionPoolExhaustedError;
      expect(performance.now() - started).toBeLessThan(1_000);
      expect(err.pool?.cause).toBe("queue_full");
      await m.close();
   });

   it("shows and applies the server's total as the cap in force where it is lower", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 8, total: 4, waitMs: 50 }),
      );
      const m = member(broker, f.driver);
      // The configured cap stays 8; the one that applies is the total, 4.
      expect(broker.status()[0]).toMatchObject({ cap: 8, capEffective: 4 });
      // And the lanes are read at 4: the query ceiling is 3.
      const queries = await Promise.all(
         [1, 2, 3].map(() => m.acquire("query", "q")),
      );
      const fourth = await m.acquire("query", "q").catch((e) => e);
      expect(fourth).toBeInstanceOf(ConnectionPoolExhaustedError);
      for (const q of queries) q.release();
      await m.close();
   });

   it("closes no idle session for a reservation that could not fit anyway", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 10, total: 6, waitMs: 50 }),
      );
      // Another database holds four of the server's six.
      const other = member(broker, f.driver, { db: "db2" });
      const elsewhere = await Promise.all(
         [1, 2, 3, 4].map(() => other.acquire("query", "q")),
      );
      const m = member(broker, f.driver);
      const held = await Promise.all([1, 2].map(() => m.acquire("query", "q")));
      held.pop()!.release();
      await tick();
      const opened = f.opened.length;
      // Two more than the server's total has room for, even with this
      // database's idle session closed.
      const refused = await m.reserve("query", 2, "attach").catch((e) => e);
      expect(refused).toBeInstanceOf(ConnectionPoolExhaustedError);
      // The idle session is still there for a statement to reuse.
      const reused = await m.acquire("query", "q");
      expect(f.opened).toHaveLength(opened);
      reused.release();
      for (const l of [...held, ...elsewhere]) l.release();
      await m.close();
      await other.close();
   });

   it("counts a reservation against the cap until it is released", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 10, waitMs: 30 }));
      const m = member(broker, f.driver);
      const release = await m.reserve("build", 3, "attach");
      expect(broker.status()[0]).toMatchObject({ open: 3, inUse: 3 });
      const err = await m.reserve("build", 1, "attach").catch((e) => e);
      expect((err as ConnectionPoolExhaustedError).pool?.lane).toBe("build");
      release();
      expect(broker.status()[0]).toMatchObject({ open: 0, inUse: 0 });
      m.close();
   });

   it("gives a pooler-mode connection a session per statement, with no lane settings", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits()), f.driver, { reuse: false });
      for (let i = 0; i < 2; i++) (await m.acquire("query", "q")).release();
      expect(f.opened).toHaveLength(2);
      expect(f.opened.every((s) => s.closed && s.lanes.length === 0)).toBe(
         true,
      );
      m.close();
   });

   it("gives the first free session to a query before metadata and build at a cap under 3", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits({ perDatabase: 1 })), f.driver);
      const held = await m.acquire("build", "b");
      const order: string[] = [];
      const build = m
         .acquire("build", "b")
         .then((l) => (order.push("build"), l));
      const meta = m
         .acquire("metadata", "m")
         .then((l) => (order.push("metadata"), l));
      const query = m
         .acquire("query", "q")
         .then((l) => (order.push("query"), l));
      held.release();
      (await query).release();
      (await meta).release();
      (await build).release();
      expect(order).toEqual(["query", "metadata", "build"]);
      m.close();
   });

   it("holds builds to 3 at a cap of 10", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ perDatabase: 10, waitMs: 30 })),
         f.driver,
      );
      const builds = await Promise.all(
         [1, 2, 3].map(() => m.acquire("build", "b")),
      );
      const fourth = await m.acquire("build", "b").catch((e) => e);
      expect((fourth as ConnectionPoolExhaustedError).pool).toMatchObject({
         lane: "build",
         cause: "lane",
      });
      for (const b of builds) b.release();
      m.close();
   });

   it("at a cap of 3 admits a build beside a query, and a query that arrives waits for it", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits({ perDatabase: 3 })), f.driver);
      const query = await m.acquire("query", "q");
      const build = await m.acquire("build", "b");
      let second = false;
      const waiting = m.acquire("query", "q").then((l) => {
         second = true;
         return l;
      });
      await tick();
      // No pre-emption: the query waits for the build's borrowed session.
      expect(second).toBe(false);
      build.release();
      (await waiting).release();
      query.release();
      m.close();
   });

   it("keeps the whole query floor for direct queries while an attach holds a session and catalog reads are busy", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const attach = broker.register<FakeSession>({
         databaseKey: "db1",
         groupKey: "duckdb-attach",
         connectionName: "duck",
         reuse: false,
         driver: f.driver,
         longLivedAttach: true,
      });
      const direct = member(broker, f.driver, { name: "pg" });
      const releaseAttach = await attach.reserve("query", 1, "attach");
      // The one slot above the floors is the attach's: a second catalog
      // read past metadata's floor would take a direct query's.
      const meta = await direct.acquire("metadata", "m");
      const secondMeta = await direct.acquire("metadata", "m").catch((e) => e);
      expect(secondMeta).toBeInstanceOf(ConnectionPoolExhaustedError);
      const queries = await Promise.all(
         [1, 2, 3].map(() => direct.acquire("query", "q")),
      );
      expect(queries).toHaveLength(3);
      for (const q of queries) q.release();
      meta.release();
      releaseAttach();
      await direct.close();
      await attach.close();
   });

   it("leaves the query floor to direct queries when an attach arrives with catalog reads at their ceiling", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const attach = broker.register<FakeSession>({
         databaseKey: "db1",
         groupKey: "duckdb-attach",
         connectionName: "duck",
         reuse: false,
         driver: f.driver,
         longLivedAttach: true,
      });
      const direct = member(broker, f.driver, { name: "pg" });
      const metas = [
         await direct.acquire("metadata", "m"),
         await direct.acquire("metadata", "m"),
      ];
      // No slot above the floors is free: the attach waits, and fails.
      const refused = await attach
         .reserve("query", 1, "attach")
         .catch((e) => e);
      expect(refused).toBeInstanceOf(ConnectionPoolExhaustedError);
      const queries = await Promise.all(
         [1, 2, 3].map(() => direct.acquire("query", "q")),
      );
      expect(queries).toHaveLength(3);
      for (const l of [...queries, ...metas]) l.release();
      await direct.close();
      await attach.close();
   });

   it("forgets a refused attach's finding once its connection is gone", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const attachOf = (name: string) =>
         broker.register<FakeSession>({
            databaseKey: "db1",
            groupKey: "duckdb-attach",
            connectionName: name,
            reuse: false,
            driver: f.driver,
            longLivedAttach: true,
         });
      const release = await attachOf("duck1").reserve("query", 1, "attach");
      const refused = attachOf("duck2");
      await refused.reserve("query", 1, "attach").catch(() => undefined);
      expect(broker.status()[0].findings).toHaveLength(1);
      broker.forgetRefusedAttaches("duck2");
      expect(broker.status()[0].findings ?? []).toEqual([]);
      release();
      await refused.close();
   });

   it("counts a queued long-lived attach in the room a second one asks for", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const attachOf = (name: string) =>
         broker.register<FakeSession>({
            databaseKey: "db1",
            groupKey: "duckdb-attach",
            connectionName: name,
            reuse: false,
            driver: f.driver,
            longLivedAttach: true,
         });
      const direct = member(broker, f.driver, { name: "pg" });
      const metas = [
         await direct.acquire("metadata", "m"),
         await direct.acquire("metadata", "m"),
      ];
      // The first waits for the slot above the floors; the second has none.
      const first = attachOf("duck1").reserve("query", 1, "attach");
      const second = await attachOf("duck2")
         .reserve("query", 1, "attach")
         .catch((e) => e);
      expect(second).toBeInstanceOf(SessionsCapTooSmallError);
      metas[1].release();
      (await first)();
      metas[0].release();
      await direct.close();
   });

   it("at cap 5 holds one long-lived attach beside direct queries, and refuses a second", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const attachOf = (name: string) =>
         broker.register<FakeSession>({
            databaseKey: "db1",
            groupKey: "duckdb-attach",
            connectionName: name,
            reuse: false,
            driver: f.driver,
            longLivedAttach: true,
         });
      const direct = member(broker, f.driver, { name: "pg" });
      const first = attachOf("duck1");
      const releaseFirst = await first.reserve("query", 1, "attach");
      // Direct queries keep the query floor of 3 beside the attach.
      const queries = await Promise.all(
         [1, 2, 3].map(() => direct.acquire("query", "q")),
      );
      const second = attachOf("duck2");
      const refused = await second
         .reserve("query", 1, "attach")
         .catch((e) => e);
      expect(refused).toBeInstanceOf(SessionsCapTooSmallError);
      expect((refused as Error).message).toContain("Connection 'duck2'");
      expect((refused as Error).message).toContain("A cap of 6");
      expect(broker.status()[0].findings).toEqual([
         expect.objectContaining({
            code: "sessions-cap-too-small",
            connection: "duck2",
            cap: 5,
         }),
      ]);
      // A direct query still runs after the refusal.
      for (const q of queries) q.release();
      const after = await direct.acquire("query", "q");
      after.release();
      releaseFirst();
      await first.close();
      await second.close();
      await direct.close();
   });

   it("serves a cold database at once with queueMax 0", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits({ queueMax: 0 })), f.driver);
      const lease = await m.acquire("query", "q");
      lease.release();
      const reserved = await m.reserve("build", 1, "attach");
      reserved();
      await m.close();
   });

   it("refuses a closed connection's waiting statements, and closes once its leases are back", async () => {
      const f = fakeDriver();
      const m = member(new SessionBroker(limits({ perDatabase: 1 })), f.driver);
      const held = await m.acquire("query", "q");
      const waiting = m.acquire("query", "q").catch((e: Error) => e);
      let closed = false;
      const closing = m.close().then(() => {
         closed = true;
      });
      expect(((await waiting) as Error).message).toContain("is closed");
      await tick();
      expect(closed).toBe(false);
      held.release();
      await closing;
      expect(f.open()).toBe(0);
   });

   it("answers a caller at its deadline while its login is still under way", async () => {
      let finishLogin: () => void = () => undefined;
      const f = fakeDriver();
      const slow: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () =>
            new Promise((resolve) => {
               finishLogin = () => void f.driver.open().then(resolve);
            }),
      };
      const broker = new SessionBroker(limits({ waitMs: 30 }));
      const m = member(broker, slow);
      const err = await m.acquire("query", "q").catch((e) => e);
      expect(err).toBeInstanceOf(SessionLoginTimeoutError);
      // The login's session goes back to the pool, its slot with it.
      finishLogin();
      await tick();
      await tick();
      expect(broker.status()[0]).toMatchObject({ open: 1, inUse: 0 });
      await m.close();
   });

   it("closes a session given back at an idle time of 0, even with a caller waiting", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ perDatabase: 1, idleMs: 0 })),
         f.driver,
      );
      const first = await m.acquire("query", "q");
      const next = m.acquire("query", "q");
      first.release();
      const second = await next;
      expect(second.session.id).not.toBe(first.session.id);
      second.release();
      await m.close();
   });

   it("lets a login run after a refusal while an attach holds a reservation", async () => {
      let refuse = true;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 50 }),
         "throw",
         undefined,
         { breakerCooldownMs: 10 },
      );
      const m = member(broker, f.driver);
      const releaseAttach = await m.reserve("query", 1, "attach");
      // Refused: during the cool-down the caller is told at once.
      const refused = await m.acquire("query", "q").catch((e) => e);
      expect(refused).toBeInstanceOf(ConnectionPoolExhaustedError);
      // One attach open, no statement session: the breaker leaves room for one.
      expect(broker.status()[0]).toMatchObject({
         breaker: "open",
         capEffective: 2,
      });
      refuse = false;
      await new Promise((r) => setTimeout(r, 30));
      const lease = await m.acquire("query", "q");
      lease.release();
      releaseAttach();
      await m.close();
   });

   it("tries a held caller's login again as the cool-down ends, though a login meanwhile closed the breaker", async () => {
      const f = fakeDriver();
      // The first login hangs until let go, the second is refused, the rest succeed.
      let letGo: () => void = () => undefined;
      let logins = 0;
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         open: async () => {
            logins += 1;
            if (logins === 1) {
               await new Promise<void>((r) => (letGo = r));
            } else if (logins === 2) {
               throw Object.assign(new Error("sorry, too many clients"), {
                  code: "53300",
               });
            }
            return f.driver.open();
         },
      };
      const broker = new SessionBroker(
         limits({ perDatabase: 2, waitMs: 2_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 50 },
      );
      const m = member(broker, driver);
      const first = m.acquire("query", "q");
      await tick();
      // Refused while the first is still logging in: its group has a session
      // coming, so it waits rather than failing at once.
      const second = m.acquire("query", "q");
      await tick();
      expect(broker.status()[0]).toMatchObject({ breaker: "open" });
      // The first login succeeds and closes the breaker; its lease stays out.
      letGo();
      const held = await first;
      expect(broker.status()[0]).toMatchObject({ breaker: "closed" });
      // The cool-down's end wakes the second, which logs in.
      const started = Date.now();
      const lease = await second;
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(logins).toBe(3);
      lease.release();
      held.release();
      await m.close();
   });

   it("backs off after a refused login with the breaker off, behind a pooler too", async () => {
      let logins = 0;
      const f = fakeDriver({
         refuse: () => {
            logins += 1;
            return true;
         },
      });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 300, breaker: false }),
         "throw",
         undefined,
         { refusedLoginBackoffMs: 100 },
      );
      // A pooler skips the login bucket, the only other brake.
      const m = member(broker, f.driver, { reuse: false });
      const err = await m.acquire("query", "q").catch((e) => e);
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      // One login, then one per back-off until the deadline: not a loop.
      expect(logins).toBeGreaterThanOrEqual(2);
      expect(logins).toBeLessThanOrEqual(4);
      await m.close();
   });

   it("raises a lowered cap after each cool-down, with no login to raise it", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ perDatabase: 3, waitMs: 50 }),
         "throw",
         undefined,
         { breakerCooldownMs: 200 },
      );
      const m = member(broker, f.driver);
      const held = [await m.acquire("query", "q")];
      refuse = true;
      await m.acquire("query", "q").catch(() => undefined);
      expect(broker.status()[0]).toMatchObject({
         breaker: "open",
         capEffective: 1,
      });
      // One step per cool-down, never all at once: every cap seen on the
      // way back, sampled far more often than a cool-down, whenever the
      // timers happen to fire.
      const seen: number[] = [1];
      const until = Date.now() + 3_000;
      while (broker.status()[0].breaker === "open" && Date.now() < until) {
         const cap = broker.status()[0].capEffective;
         if (cap !== seen[seen.length - 1]) seen.push(cap);
         await new Promise((r) => setTimeout(r, 5));
      }
      const last = broker.status()[0].capEffective;
      if (last !== seen[seen.length - 1]) seen.push(last);
      expect(seen).toEqual([1, 2, 3]);
      expect(broker.status()[0].breaker).toBe("closed");
      for (const l of held) l.release();
      await m.close();
   });

   describe("a caller whose own login outlasts sessions.waitMs", () => {
      const slowDriver = (f: ReturnType<typeof fakeDriver>, fail: boolean) => {
         let finish: () => void = () => undefined;
         const driver: SessionDriver<FakeSession> = {
            ...f.driver,
            open: async () => {
               await new Promise<void>((r) => (finish = r));
               if (fail) throw new Error("connect ETIMEDOUT 10.0.0.1:5432");
               return f.driver.open();
            },
         };
         return { driver, finish: () => finish() };
      };

      it("is told the database did not finish its login, not that the pool is full, and the session still joins the pool", async () => {
         const f = fakeDriver();
         const slow = slowDriver(f, false);
         const broker = new SessionBroker(limits({ waitMs: 30 }));
         const m = member(broker, slow.driver);
         const err = await m.acquire("query", "q").catch((e) => e);
         expect(err).toBeInstanceOf(SessionLoginTimeoutError);
         expect(err).not.toBeInstanceOf(ConnectionPoolExhaustedError);
         expect((err as Error).message).toBe(
            "Connection 'pg' did not finish logging in to its database within 0.03 s (sessions.waitMs)",
         );
         // Answered as the database being unreachable, with this message.
         const answer = internalErrorToHttpError(err, { log: false });
         expect(answer.json.reason).toBe("CONNECTION_FAILED");
         expect(answer.json.message).toBe((err as Error).message);
         // A build reads it as retryable, not as the broker's refusal; a
         // load reads it as a transient database failure, not the cap.
         expect(classifyBuildError(err)).toBe(true);
         expect(brokerRefusalFields(err)).toBeUndefined();
         expect(isTransientDatabaseMessage((err as Error).message)).toBe(true);
         // A connection name with a quote in it reads the same.
         expect(
            isTransientDatabaseMessage(
               "Connection 'ware'house' did not finish logging in to its database within 10 s (sessions.waitMs)",
            ),
         ).toBe(true);
         expect(databaseBusyMarker((err as Error).message)).toBeUndefined();
         // The login carries on, and its session goes to the pool.
         slow.finish();
         await tick();
         expect(broker.status()[0]).toMatchObject({ open: 1, inUse: 0 });
         expect(f.opened).toHaveLength(1);
         await m.close();
      });

      it("gives its slot back when the login it outlasted then fails", async () => {
         const f = fakeDriver();
         const slow = slowDriver(f, true);
         const broker = new SessionBroker(limits({ waitMs: 30 }));
         const m = member(broker, slow.driver);
         const err = await m.acquire("query", "q").catch((e) => e);
         expect(err).toBeInstanceOf(SessionLoginTimeoutError);
         slow.finish();
         await tick();
         expect(broker.status()[0]).toMatchObject({ open: 0, inUse: 0 });
         await m.close();
      });

      it("frees the slot of a login it outlasted that then fails, so the next caller logs in", async () => {
         const f = fakeDriver();
         let finish: () => void = () => undefined;
         let first = true;
         const driver: SessionDriver<FakeSession> = {
            ...f.driver,
            open: async () => {
               if (first) {
                  first = false;
                  await new Promise<void>((r) => (finish = r));
                  throw new Error("connect ETIMEDOUT 10.0.0.1:5432");
               }
               return f.driver.open();
            },
         };
         // A cap of 1: a slot still counted as opening would refuse the next.
         const broker = new SessionBroker(
            limits({ waitMs: 30, perDatabase: 1 }),
         );
         const m = member(broker, driver);
         await m.acquire("query", "q").catch(() => undefined);
         finish();
         await tick();
         const next = await m.acquire("query", "q");
         next.release();
         await m.close();
      });
   });

   describe("a round trip the database never answers", () => {
      const quick = { loginMs: 30, roundTripMs: 30 };
      const never = () => new Promise<never>(() => undefined);

      it("gives a hung login's slot back, and closes the session if it answers late", async () => {
         const f = fakeDriver();
         let late: (s: FakeSession) => void = () => undefined;
         let hang = true;
         const driver: SessionDriver<FakeSession> = {
            ...f.driver,
            open: () => {
               if (!hang) return f.driver.open();
               hang = false;
               return new Promise((resolve) => (late = resolve));
            },
         };
         const broker = new SessionBroker(
            limits({ perDatabase: 1 }),
            "throw",
            undefined,
            quick,
         );
         const m = member(broker, driver);
         const err = await m.acquire("query", "q").catch((e) => e);
         expect(err).toBeInstanceOf(SessionRoundTripTimeout);
         expect(broker.status()[0]).toMatchObject({ open: 0, inUse: 0 });
         // The slot is really back: at a cap of 1 the next login gets it
         // while the hung one has still not answered.
         const next = await m.acquire("query", "q");
         next.release();
         const answered: FakeSession = {
            id: 99,
            broken: false,
            closed: false,
            lanes: [],
            resets: 0,
         };
         late(answered);
         await tick();
         expect(answered.closed).toBe(true);
         await m.close();
      });

      it("destroys a session whose reset hangs, freeing its slot", async () => {
         const f = fakeDriver();
         const driver: SessionDriver<FakeSession> = {
            ...f.driver,
            reset: never,
         };
         const broker = new SessionBroker(
            limits({ perDatabase: 1 }),
            "throw",
            undefined,
            quick,
         );
         const m = member(broker, driver);
         const first = await m.acquire("query", "q");
         first.release();
         await new Promise((r) => setTimeout(r, 60));
         expect(first.session.closed).toBe(true);
         expect(broker.status()[0]).toMatchObject({ open: 0 });
         await m.close();
      });

      it("destroys a session whose lane settings hang, and serves the caller another", async () => {
         const f = fakeDriver();
         let hang = true;
         const driver: SessionDriver<FakeSession> = {
            ...f.driver,
            lend: (s, lane, path) =>
               hang ? ((hang = false), never()) : f.driver.lend(s, lane, path),
         };
         const broker = new SessionBroker(
            limits({ perDatabase: 1, waitMs: 1_000 }),
            "throw",
            undefined,
            quick,
         );
         const m = member(broker, driver);
         const lease = await m.acquire("query", "q");
         expect(f.opened[0].closed).toBe(true);
         expect(lease.session.id).toBe(f.opened[1].id);
         lease.release();
         await m.close();
      });
   });

   it("closes another group's idle session only once a login may run", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({
            perDatabase: 1,
            loginsPerSecond: 1,
            loginBurst: 1,
            waitMs: 50,
         }),
      );
      const a = member(broker, f.driver, { group: "ga" });
      const b = member(broker, f.driver, { group: "gb" });
      (await a.acquire("query", "q")).release();
      await tick();
      // The bucket is empty: b's login cannot run, so a's idle session stays.
      const refused = await b.acquire("query", "q").catch((e) => e);
      expect((refused as ConnectionPoolExhaustedError).pool?.cause).toBe(
         "login_rate",
      );
      expect(f.opened[0].closed).toBe(false);
      await a.close();
      await b.close();
   });

   it("serves a caller whose login was refused once a session comes free before its deadline", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const m = member(
         new SessionBroker(limits({ perDatabase: 5, waitMs: 1_000 })),
         f.driver,
      );
      const held = await m.acquire("query", "q");
      refuse = true;
      const waiting = m.acquire("query", "q");
      await tick();
      refuse = false;
      held.release();
      const lease = await waiting;
      expect(lease.session.id).toBe(held.session.id);
      lease.release();
      await m.close();
   });

   it("retires a group once no connection uses it and its sessions are closed", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits());
      let retired = 0;
      const m = broker.register<FakeSession>({
         databaseKey: "db1",
         groupKey: "rotated",
         connectionName: "pg",
         reuse: true,
         driver: f.driver,
         onGroupRetired: () => retired++,
      });
      const lease = await m.acquire("query", "q");
      const closing = m.close();
      expect(retired).toBe(0);
      lease.release();
      await closing;
      expect(retired).toBe(1);
   });

   it("renames a database for a connection still reaching it once the first one leaves", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits());
      const first = member(broker, f.driver, { name: "first" });
      const second = member(broker, f.driver, { name: "second", group: "g2" });
      // The metrics' connection label: the first connection that reached it.
      expect(broker.gauges()[0].connection).toBe("first");
      await first.close();
      expect(broker.gauges()[0].connection).toBe("second");
      expect(broker.status()[0].connections).toEqual([
         { connection: "second" },
      ]);
      await second.close();
   });

   it("lists each environment's connections to one database in one entry, and one name's databases apart", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits());
      const join = (db: string, environment: string, connection: string) =>
         broker.register<FakeSession>({
            databaseKey: db,
            groupKey: `${environment}/${connection}`,
            connectionName: connection,
            environment,
            reuse: true,
            driver: f.driver,
         });
      // Two environments, each with a `warehouse`, at different databases.
      const a = join("sales_db", "prod", "warehouse");
      const b = join("ops_db", "staging", "warehouse");
      // Two connections, in two environments, to one database.
      const c = join("sales_db", "staging", "reporting");
      const byDatabase = () =>
         broker
            .status()
            .map((d) => d.connections)
            .sort((x, y) => x.length - y.length);
      expect(byDatabase()).toEqual([
         [{ environment: "staging", connection: "warehouse" }],
         [
            { environment: "prod", connection: "warehouse" },
            { environment: "staging", connection: "reporting" },
         ],
      ]);
      for (const m of [a, b, c]) await m.close();
   });

   it("tries no login during the cool-down after a refusal", async () => {
      let refusals = 0;
      const f = fakeDriver({ refuse: () => (refusals++, true) });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 200 }),
         "throw",
         undefined,
         { breakerCooldownMs: 10_000 },
      );
      const m = member(broker, f.driver);
      await Promise.all(
         [1, 2, 3].map(() => m.acquire("query", "q").catch(() => undefined)),
      );
      // Three callers, 200 ms each: their three logins went out together,
      // and once refused, none was tried again; they waited.
      expect(refusals).toBe(3);
      await m.close();
   });

   it("lets a pooler-mode connection log in past the login rate, under its cap", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(
            limits({
               perDatabase: 2,
               loginsPerSecond: 1,
               loginBurst: 1,
               waitMs: 50,
            }),
         ),
         f.driver,
         { reuse: false },
      );
      // Ten statements one after another, each its own login: none waits
      // on the bucket's one token a second.
      for (let i = 0; i < 10; i++) (await m.acquire("query", "q")).release();
      expect(f.opened).toHaveLength(10);
      // The cap still holds.
      const held = [
         await m.acquire("query", "q"),
         await m.acquire("query", "q"),
      ];
      const third = await m.acquire("query", "q").catch((e) => e);
      expect((third as ConnectionPoolExhaustedError).pool?.cause).toBe("cap");
      for (const l of held) l.release();
      await m.close();
   });

   it("tells a caller refused at login in the cool-down why, though its queue is full", async () => {
      const f = fakeDriver({ refuse: () => true });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 2_000, queueMax: 0 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      const m = member(broker, f.driver);
      const err = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(err.pool?.cause).toBe("breaker");
      expect(err.retryAfterSeconds).toBe(3);
      await m.close();
   });

   it("refuses a queued long-lived attach whose room went while it waited", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 6, waitMs: 2_000 }),
      );
      const direct = member(broker, f.driver, { name: "pg" });
      // The query lane at its ceiling of 5: the attach waits.
      const held = await Promise.all(
         [1, 2, 3, 4, 5].map(() => direct.acquire("query", "q")),
      );
      const attach = broker.register<FakeSession>({
         databaseKey: "db1",
         groupKey: "duckdb-attach",
         connectionName: "duck",
         reuse: false,
         driver: f.driver,
         longLivedAttach: true,
      });
      const waiting = attach.reserve("query", 1, "attach").catch((e) => e);
      await tick();
      // A connection with a sessionLimit of 3 leaves no room above the floor.
      const limited = member(broker, f.driver, {
         name: "pg_limited",
         sessionLimit: 3,
      });
      for (const l of held) l.release();
      expect(await waiting).toBeInstanceOf(SessionsCapTooSmallError);
      await limited.close();
      await attach.close();
      await direct.close();
   });

   it.each([5, 6])(
      "at cap %i admits a build's attach beside a long-lived attach",
      async (cap) => {
         const f = fakeDriver();
         const broker = new SessionBroker(
            limits({ perDatabase: cap, waitMs: 50 }),
         );
         const attach = broker.register<FakeSession>({
            databaseKey: "db1",
            groupKey: "duckdb-attach",
            connectionName: "duck",
            reuse: false,
            driver: f.driver,
            longLivedAttach: true,
         });
         const releaseLongLived = await attach.reserve("query", 1, "attach");
         const build = member(broker, f.driver, { name: "pg" });
         // Builds never starve beside the attach.
         const releaseBuild = await build.reserve("build", 1, "attach");
         // And a direct query still runs.
         const query = await build.acquire("query", "q");
         query.release();
         releaseBuild();
         releaseLongLived();
         await build.close();
         await attach.close();
      },
   );

   it.each([1, 2, 3])(
      "refuses a federated build's attach at cap %i, naming the cap of 4 it needs",
      async (cap) => {
         const f = fakeDriver();
         const broker = new SessionBroker(
            limits({ perDatabase: cap, waitMs: 2_000 }),
         );
         const m = broker.register<FakeSession>({
            databaseKey: "db1",
            groupKey: "build-attach",
            connectionName: "src",
            environment: "e",
            reuse: false,
            driver: f.driver,
         });
         const started = performance.now();
         const refused = await m.reserve("build", 1, "attach").catch((e) => e);
         // At once, not after the wait.
         expect(performance.now() - started).toBeLessThan(1_000);
         expect(refused).toBeInstanceOf(SessionsCapTooSmallError);
         expect((refused as Error).message).toContain("Connection 'src'");
         expect((refused as Error).message).toContain("A cap of 4");
         expect(broker.refusalsFor("e")).toEqual([
            expect.objectContaining({
               code: "sessions-cap-too-small",
               connection: "src",
               cap,
            }),
         ]);
         await m.close();
      },
   );

   it("holds every statement to sessions.statementsPerDatabase but a build's own under its reservation", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 10, statementsPerDatabase: 1, waitMs: 50 }),
      );
      const m = member(broker, f.driver);
      const first = await m.acquire("query", "q");
      // A second statement waits for the limit, a build with no attach too.
      expect(await m.acquire("query", "q").catch((e) => e)).toBeInstanceOf(
         ConnectionPoolExhaustedError,
      );
      expect(
         await withSessionScope({ lane: "build" }, () =>
            m.acquire("build", "b").catch((e) => e),
         ),
      ).toBeInstanceOf(ConnectionPoolExhaustedError);
      // A federated build's own statement, under its attach's reservation, is not held.
      const releaseAttach = await m.reserve("build", 1, "attach");
      const reservations = new Map([["db1", { k: 1, active: 0 }]]);
      const own = await withSessionScope({ lane: "build", reservations }, () =>
         m.acquire("build", "b"),
      );
      own.release();
      releaseAttach();
      first.release();
      await m.close();
   });

   it("keeps a waiter held for the login rate at the head: a later caller does not pass it", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({
            perDatabase: 5,
            loginsPerSecond: 20,
            loginBurst: 1,
            waitMs: 2_000,
         }),
      );
      const a = member(broker, f.driver, { group: "a" });
      const b = member(broker, f.driver, { group: "b" });
      // B's session, idle; the one token spent.
      (await b.acquire("query", "q")).release();
      await tick();
      // A needs a login and waits for the next token (50 ms); B could reuse
      // its own idle session at once, but waits behind A.
      const started = performance.now();
      const first = a.acquire("query", "q");
      await tick();
      const second = b.acquire("query", "q").then((l) => ({
         l,
         at: performance.now() - started,
      }));
      const [lease, later] = await Promise.all([first, second]);
      expect(later.at).toBeGreaterThanOrEqual(40);
      const leases = [lease, later.l];
      for (const l of leases) l.release();
      await a.close();
      await b.close();
   });

   it("holds a build's own catalog reads to the catalog lane's two at once", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 10, waitMs: 50 }));
      const m = member(broker, f.driver);
      const reads = [
         await m.acquire("metadata", "m"),
         await m.acquire("metadata", "m"),
      ];
      const releaseAttach = await m.reserve("build", 1, "attach");
      const reservations = new Map([["db1", { k: 1, active: 0 }]]);
      const third = await withSessionScope(
         { lane: "metadata", reservations },
         () => m.acquire("metadata", "m").catch((e) => e),
      );
      expect((third as ConnectionPoolExhaustedError).pool?.cause).toBe(
         "statements",
      );
      for (const r of reads) r.release();
      releaseAttach();
      await m.close();
   });

   it("keeps a refused attach's finding with no other member, and reads it against the attaches held now", async () => {
      const f = fakeDriver();
      let cap = 5;
      const broker = new SessionBroker(() => ({
         ...limits({ waitMs: 50 })(),
         perDatabase: cap,
      }));
      const attachOf = (name: string) =>
         broker.register<FakeSession>({
            databaseKey: "db_alone",
            groupKey: "duckdb-attach",
            connectionName: name,
            environment: "e",
            reuse: false,
            driver: f.driver,
            longLivedAttach: true,
         });
      const first = attachOf("duck1");
      const release = await first.reserve("query", 1, "attach");
      const second = attachOf("duck2");
      await second.reserve("query", 1, "attach").catch(() => undefined);
      await second.close();
      expect(broker.refusalsFor("e")).toHaveLength(1);
      // The first attach leaves: the second needs only another load now.
      release();
      await first.close();
      expect(broker.refusalsFor("e")).toEqual([]);
      broker.forgetRefusedAttaches("duck2", "e");
      // At a cap with no room even alone, the finding stands with no member.
      cap = 3;
      const lone = attachOf("duck3");
      await lone.reserve("query", 1, "attach").catch(() => undefined);
      await lone.close();
      expect(broker.refusalsFor("e")).toEqual([
         expect.objectContaining({ connection: "duck3" }),
      ]);
      broker.forgetRefusedAttaches("duck3", "e");
      expect(broker.status().some((d) => d.findings)).toBe(false);
   });

   it("never lets a build's own statement take the slot held for catalog reads", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const m = member(broker, f.driver);
      // A build's attach, then the query floor: four of five, metadata's
      // floor the one left.
      const releaseAttach = await m.reserve("build", 1, "attach");
      const queries = await Promise.all(
         [1, 2, 3].map(() => m.acquire("query", "q")),
      );
      const reservations = new Map([["db1", { k: 1, active: 0 }]]);
      const own = await withSessionScope({ lane: "build", reservations }, () =>
         m.acquire("build", "b").catch((e) => e),
      );
      expect(own).toBeInstanceOf(ConnectionPoolExhaustedError);
      // A catalog read still gets its floor.
      const read = await m.acquire("metadata", "m");
      read.release();
      for (const q of queries) q.release();
      releaseAttach();
      await m.close();
   });

   it("serves another build while one build's statements fill its own reservation", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 10, waitMs: 200 }),
      );
      const m = member(broker, f.driver);
      const grant = { k: 1, active: 0 };
      const reservations = new Map([["db1", grant]]);
      const releaseAttach = await m.reserve("build", 1, "attach");
      const { own, queued } = await withSessionScope(
         { lane: "build", reservations },
         async () => {
            const own = await m.acquire("build", "b");
            // Its reservation is full: this one waits for its own statement.
            const queued = m.acquire("build", "b");
            await tick();
            return { own, queued };
         },
      );
      let got = false;
      void queued.then(() => (got = true));
      // Another build, with no reservation here, fits the lane's ceiling.
      const other = await withSessionScope({ lane: "build" }, () =>
         m.acquire("build", "b"),
      );
      // The first build's second statement still waits for its own.
      await tick();
      expect(got).toBe(false);
      other.release();
      own.release();
      (await queued).release();
      releaseAttach();
      await m.close();
   });

   it("refuses a queued federated attach when the cap drops below 4 while it waits", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 2_000 }),
      );
      const m = member(broker, f.driver);
      // The build lane's one attach at cap 5: the next build's waits.
      const releaseFirst = await withSessionScope({ lane: "build" }, () =>
         m.reserve("build", 1, "attach"),
      );
      const second = withSessionScope({ lane: "build" }, () =>
         m.reserve("build", 1, "attach"),
      ).catch((e) => e);
      await tick();
      expect(m.waiting()).toBe(1);
      // Another connection to the database lowers its cap to 2.
      const low = member(broker, f.driver, { name: "low", sessionLimit: 2 });
      releaseFirst();
      expect(await second).toBeInstanceOf(SessionsCapTooSmallError);
      await low.close();
      await m.close();
   });

   it("admits a second build's attach at cap 6 while the first build's statement runs", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 6, waitMs: 50 }));
      const m = member(broker, f.driver);
      const reservations = new Map<string, { k: number; active: number }>();
      const releaseFirst = await withSessionScope(
         { lane: "build", reservations },
         () => m.reserve("build", 1, "attach"),
      );
      reservations.set("db1", { k: 1, active: 0 });
      const statement = await withSessionScope(
         { lane: "build", reservations },
         () => m.acquire("build", "b"),
      );
      // The first build's statement is not a second build: the lane's
      // ceiling of 2 still has room for one more attach.
      const releaseSecond = await withSessionScope({ lane: "build" }, () =>
         m.reserve("build", 1, "attach"),
      );
      // A third build's attach is past the ceiling.
      const third = await withSessionScope({ lane: "build" }, () =>
         m.reserve("build", 1, "attach").catch((e) => e),
      );
      expect(third).toBeInstanceOf(ConnectionPoolExhaustedError);
      releaseSecond();
      statement.release();
      releaseFirst();
      await m.close();
   });

   it("runs a build's own statement past another build's queued attach", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 2_000 }),
      );
      const m = member(broker, f.driver);
      const reservations = new Map<string, { k: number; active: number }>();
      const releaseAttach = await withSessionScope(
         { lane: "build", reservations },
         () => m.reserve("build", 1, "attach"),
      );
      reservations.set("db1", { k: 1, active: 0 });
      // A second build's attach waits: the lane holds one at cap 5.
      const second = withSessionScope({ lane: "build" }, () =>
         m.reserve("build", 1, "attach"),
      ).catch((e) => e);
      await tick();
      expect(m.waiting()).toBe(1);
      // The first build's own statement runs inside its reservation now,
      // not after the second build's attach gives up.
      const started = Date.now();
      const own = await withSessionScope({ lane: "build", reservations }, () =>
         m.acquire("build", "b"),
      );
      expect(Date.now() - started).toBeLessThan(500);
      expect(m.waiting()).toBe(1);
      own.release();
      reservations.delete("db1");
      releaseAttach();
      // The first build's attach freed: the second build's is served.
      const secondRelease = await second;
      expect(typeof secondRelease).toBe("function");
      (secondRelease as () => void)();
      await m.close();
   });

   it("tries the waiters behind one that leaves at its deadline", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 200 }));
      const m = member(broker, f.driver);
      const held = await Promise.all(
         [1, 2, 3].map(() => m.acquire("query", "q")),
      );
      // Two more than the query ceiling of 4 leaves: it waits, at the head.
      const big = m.reserve("query", 2, "attach").catch((e) => e);
      await new Promise((r) => setTimeout(r, 100));
      // One fits, but waits behind it until it leaves, 100 ms before its
      // own deadline: only the head's leaving can serve it in time.
      const small = m.acquire("query", "q");
      await tick();
      expect(m.waiting()).toBe(2);
      expect(await big).toBeInstanceOf(ConnectionPoolExhaustedError);
      const lease = await small;
      lease.release();
      for (const l of held) l.release();
      await m.close();
   });

   it("runs a build's own statements under its attach's reservation at cap 5", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 5, waitMs: 50 }));
      const m = member(broker, f.driver);
      const reservations = new Map<string, { k: number; active: number }>();
      await withSessionScope({ lane: "build", reservations }, async () => {
         // The build's federated attach: the build lane's one session.
         const release = await m.reserve("build", 1, "attach");
         reservations.set("db1", { k: 1, active: 0 });
         // Another build's statement waits behind it: the lane is full.
         const other = await withSessionScope({ reservations: undefined }, () =>
            m.acquire("build", "b").catch((e) => e),
         );
         expect((other as ConnectionPoolExhaustedError).pool?.cause).toBe(
            "lane",
         );
         // The build's own statement runs under its reservation, a real
         // session within the cap.
         const own = await m.acquire("build", "b");
         expect(broker.status()[0]).toMatchObject({ open: 2, cap: 5 });
         own.release();
         reservations.delete("db1");
         release();
      });
      await m.close();
   });

   it("fails a caller that needs a login during the cool-down at once", async () => {
      let attempts = 0;
      const f = fakeDriver({
         refuse: () => {
            attempts += 1;
            return true;
         },
      });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 5_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      const m = member(broker, f.driver);
      const started = performance.now();
      const first = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      const second = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      // Told at once, not after the 5 s wait, with the cool-down left.
      expect(performance.now() - started).toBeLessThan(1_000);
      for (const refused of [first, second]) {
         expect(refused.pool?.cause).toBe("breaker");
         expect(refused.retryAfterSeconds).toBe(3);
         // And the HTTP answer says so, not the default 5 s.
         const answer = internalErrorToHttpError(refused, { log: false });
         expect(answer.status).toBe(503);
         expect(answer.headers?.["Retry-After"]).toBe("3");
      }
      // One login, the first's: none was tried for the second.
      expect(attempts).toBe(1);
      await m.close();
   });

   it("records a caller's wait once, though it was served for a login and then told", async () => {
      const waits = spyOn(metrics, "recordSessionWait");
      try {
         const f = fakeDriver({ refuse: () => true });
         const broker = new SessionBroker(
            limits({ perDatabase: 5, waitMs: 5_000 }),
            "throw",
            undefined,
            { breakerCooldownMs: 3_000 },
         );
         const m = member(broker, f.driver);
         waits.mockClear();
         await m.acquire("query", "q").catch(() => undefined);
         await m.acquire("query", "q").catch(() => undefined);
         // Two callers, two waits: the first was served for a login, refused
         // and requeued, then told; the second was told at once.
         expect(waits).toHaveBeenCalledTimes(2);
         await m.close();
      } finally {
         waits.mockRestore();
      }
   });

   it("fails a pooler's caller at once during the cool-down, though another statement holds a session", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 2_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      // Behind a pooler a session is never lent again: only a login serves.
      const m = member(broker, f.driver, { reuse: false });
      const held = await m.acquire("query", "q");
      refuse = true;
      const started = performance.now();
      const refused = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(performance.now() - started).toBeLessThan(1_000);
      expect(refused.pool?.cause).toBe("breaker");
      held.release();
      await m.close();
   });

   it("serves a caller from a session that comes free during the cool-down", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 5_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      const m = member(broker, f.driver);
      const held = await m.acquire("query", "q");
      refuse = true;
      const waiting = m.acquire("query", "q");
      await tick();
      held.release();
      const lease = await waiting;
      expect(lease.session.id).toBe(held.session.id);
      lease.release();
      await m.close();
   });
});

describe("connection test probes", () => {
   /** Two catalog reads holding the metadata lane at a cap of 4, as the service's log showed. */
   async function saturatedMetadata(perDatabase: number) {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase, waitMs: 60 }));
      const live = member(broker, f.driver);
      const reads = [
         await live.acquire("metadata", "schema"),
         await live.acquire("metadata", "schema"),
      ];
      const probe = member(broker, f.driver, {
         name: "probe",
         group: "probe:1",
         reuse: false,
         probe: true,
      });
      return { live, reads, probe };
   }

   it("admits a probe beside the lane's ceiling and catalog limit, a free session under the cap", () => {
      // Cap 4: metadata's ceiling is 2 and both are held; the probe takes
      // the session past it, leaving direct queries one of their floor.
      expect(
         laneAdmits("metadata", 1, 4, { query: 0, metadata: 2, build: 0 }),
      ).toBe(false);
      expect(probeAdmits(1, 4, { query: 0, metadata: 2, build: 0 })).toBe(true);
      // Never the last direct-query slot of a floor, never past the cap.
      expect(probeAdmits(1, 4, { query: 0, metadata: 3, build: 0 })).toBe(
         false,
      );
      expect(probeAdmits(1, 2, { query: 0, metadata: 2, build: 0 })).toBe(
         false,
      );
      expect(probeAdmits(1, 2, { query: 0, metadata: 1, build: 0 })).toBe(true);
   });

   it("serves a connection test at once while two catalog reads hold the metadata lane", async () => {
      const { live, reads, probe } = await saturatedMetadata(4);
      // A third catalog read waits behind them; the probe passes it.
      let third = false;
      const queuedRead = live.acquire("metadata", "schema").then((l) => {
         third = true;
         return l;
      });
      const lease = await probe.acquire("metadata", "test");
      expect(lease).toBeDefined();
      expect(third).toBe(false);
      lease.release();
      await tick();
      // The probe's session never counted as a catalog read's.
      expect(third).toBe(false);
      reads[0].release();
      (await queuedRead).release();
      reads[1].release();
      live.close();
      probe.close();
   });

   it("serves the probe when the metadata statement limit, not the lane's ceiling, binds", async () => {
      // Cap 10: metadata's ceiling is 4, METADATA_STATEMENT_LIMIT is 2.
      const { live, reads, probe } = await saturatedMetadata(10);
      const lease = await probe.acquire("metadata", "test");
      lease.release();
      for (const r of reads) r.release();
      live.close();
      probe.close();
   });

   it("still holds a probe to the database's cap, and to its own allowance of one", async () => {
      const cap = await saturatedMetadata(2);
      const err = (await cap.probe
         .acquire("metadata", "test")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(err.pool?.cause).toBe("cap");
      for (const r of cap.reads) r.release();
      cap.live.close();
      cap.probe.close();

      const allowance = await saturatedMetadata(10);
      const first = await allowance.probe.acquire("metadata", "test");
      const second = (await allowance.probe
         .acquire("metadata", "test")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(second.pool?.cause).toBe("statements");
      first.release();
      for (const r of allowance.reads) r.release();
      allowance.live.close();
      allowance.probe.close();
   });
});

describe("connection test probes beside catalog reads", () => {
   function setup(overrides: Partial<BrokerLimits>) {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ waitMs: 60, ...overrides }));
      const live = member(broker, f.driver);
      const probe = member(broker, f.driver, {
         name: "probe",
         group: "probe:1",
         reuse: false,
         probe: true,
      });
      return { live, probe };
   }
   /** "served" (the lease given back at once), or the refusal's cause. */
   const cause = (p: Promise<{ release: () => void }>) =>
      p.then(
         (lease) => (lease.release(), "served"),
         (e: ConnectionPoolExhaustedError) => e.pool?.cause,
      );

   it("keeps the catalog lane's floor while a probe holds a session", async () => {
      // Cap 4: query's floor 2, metadata's 1. A probe's session is not a
      // catalog read's: queries still leave the catalog floor's slot.
      const { live, probe } = setup({ perDatabase: 4 });
      const test = await probe.acquire("metadata", "test");
      const queries = [
         await live.acquire("query", "q"),
         await live.acquire("query", "q"),
      ];
      expect(await cause(live.acquire("query", "q"))).toBe("lane");
      expect(await cause(live.acquire("metadata", "schema"))).toBe("served");
      for (const q of queries) q.release();
      test.release();
      live.close();
      probe.close();
   });

   it("leaves a direct query room to enter beside a probe and a build", () => {
      // Cap 3, an in-warehouse build holds one session: a probe would leave
      // the one free session that query admission keeps for the catalog
      // floor, so no direct query could enter.
      expect(probeAdmits(1, 3, { query: 0, metadata: 0, build: 1 })).toBe(
         false,
      );
      expect(probeAdmits(1, 3, { query: 0, metadata: 0, build: 0 })).toBe(true);
      // A direct query already holding a session needs nothing kept.
      expect(probeAdmits(1, 3, { query: 1, metadata: 0, build: 1 })).toBe(true);
   });

   it("tells a probe at once in the breaker's cool-down, with the cool-down left", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ perDatabase: 5, waitMs: 2_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      const live = member(broker, f.driver);
      const held = [
         await live.acquire("query", "q"),
         await live.acquire("query", "q"),
      ];
      // A refused login lowers the cap below the sessions held.
      refuse = true;
      const pooled = member(broker, f.driver, { group: "g3", reuse: false });
      await pooled.acquire("query", "q").catch(() => undefined);
      const probe = member(broker, f.driver, {
         name: "probe",
         group: "probe:1",
         reuse: false,
         probe: true,
      });
      const started = performance.now();
      const refused = (await probe
         .acquire("metadata", "test")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(performance.now() - started).toBeLessThan(1_000);
      expect(refused.pool?.cause).toBe("breaker");
      expect(refused.retryAfterSeconds).toBe(3);
      for (const l of held) l.release();
      await live.close();
      await pooled.close();
      await probe.close();
   });

   it("gives a freed session to an older catalog read that may take it before a newer probe", async () => {
      // Cap 2: no floors. Two queries fill it; a catalog read, then a test,
      // wait for the cap.
      const { live, probe } = setup({ perDatabase: 2, waitMs: 2_000 });
      const queries = [
         await live.acquire("query", "q"),
         await live.acquire("query", "q"),
      ];
      const order: string[] = [];
      const read = live.acquire("metadata", "schema").then((l) => {
         order.push("read");
         return l;
      });
      await tick();
      const test = probe.acquire("metadata", "test").then((l) => {
         order.push("test");
         return l;
      });
      await tick();
      // Destroyed, not reset: either waiter could log in to its slot.
      queries[0].release(true);
      (await read).release();
      (await test).release();
      expect(order).toEqual(["read", "test"]);
      queries[1].release();
      live.close();
      probe.close();
   });

   it("bounds catalog reads' queue by catalog waiters, and probes' by probes", async () => {
      const { live, probe } = setup({ perDatabase: 4, queueMax: 1 });
      const reads = [
         await live.acquire("metadata", "schema"),
         await live.acquire("metadata", "schema"),
      ];
      const test = await probe.acquire("metadata", "test");
      // One probe waits for the allowance: it does not fill the catalog queue.
      const waitingProbe = cause(probe.acquire("metadata", "test"));
      const waitingRead = cause(live.acquire("metadata", "schema"));
      // A second of each kind finds its own kind's queue full.
      expect(await cause(live.acquire("metadata", "schema"))).toBe(
         "queue_full",
      );
      expect(await cause(probe.acquire("metadata", "test"))).toBe("queue_full");
      test.release();
      expect(await waitingProbe).toBe("served");
      reads[0].release();
      expect(await waitingRead).toBe("served");
      reads[1].release();
      live.close();
      probe.close();
   });
});

describe("the exhaustion log", () => {
   type Line = {
      holders: Record<string, unknown>[];
      holdersNotListed?: number;
   };
   /** The holders the next refusal on `m` logs, and the refusal. */
   async function refusedLine(m: ReturnType<typeof member>) {
      const warn = spyOn(logger, "warn");
      try {
         const err = (await m
            .acquire("query", "query")
            .catch((e) => e)) as ConnectionPoolExhaustedError;
         const calls = warn.mock.calls as unknown as [string, Line][];
         const line = calls.find(
            ([message]) => message === "Database sessions exhausted",
         )![1];
         return { err, line };
      } finally {
         warn.mockRestore();
      }
   }

   it("names who holds the database's sessions, oldest first, never in the 503's pool", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ perDatabase: 2, waitMs: 40 }));
      const m = member(broker, f.driver);
      const duck = member(broker, f.driver, { group: "g2", name: "duck" });
      const read = await m.acquire("metadata", "schema");
      await tick();
      const release = await duck.reserve("query", 1, "attach");
      const { err, line } = await refusedLine(m);
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(err.pool).not.toHaveProperty("holders");
      expect(JSON.stringify(err.pool)).not.toContain("schema");
      expect(line.holders).toEqual([
         {
            lane: "metadata",
            path: "schema",
            connection: "pg",
            ageMs: expect.any(Number),
         },
         {
            lane: "query",
            path: "attach",
            connection: "duck",
            ageMs: expect.any(Number),
            reservation: true,
         },
      ]);
      expect(line.holders[0].ageMs as number).toBeGreaterThan(
         line.holders[1].ageMs as number,
      );
      expect(line.holdersNotListed).toBeUndefined();

      // Given back, a session leaves the list.
      read.release();
      release();
      await tick();
      const held = [
         await m.acquire("query", "query"),
         await m.acquire("query", "query"),
      ];
      const again = await refusedLine(m);
      expect(again.line.holders.map((h) => h.path)).toEqual(["query", "query"]);
      for (const l of held) l.release();
      m.close();
      duck.close();
   });
});
