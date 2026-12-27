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
   SessionsCapTooSmallError,
   type SessionDriver,
   breakerSplit,
   CatalogReadOnUserPoolError,
} from "./broker";
import { type Lane, withSessionScope, withSessionWaitDeadline } from "./scope";
import { withCancelRecord } from "../connections/statement_cancel";
import { sessionTotals } from "../../test_helpers/session_totals";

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
      queryPoolSize: 5,
      buildPoolSize: 2,
      total: 64,
      waitMs: 2_000,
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

const tick = () => new Promise((r) => setTimeout(r, 5));

function member(
   broker: SessionBroker,
   driver: SessionDriver<FakeSession>,
   extra: {
      group?: string;
      name?: string;
      environment?: string;
      reuse?: boolean;
      probe?: boolean;
      role?: "user" | "catalog";
      poolSizes?: { query?: number; build?: number };
   } = {},
) {
   return broker.register<FakeSession>({
      ...(extra.probe ? { probe: true as const } : {}),
      ...(extra.role ? { role: extra.role } : {}),
      ...(extra.environment ? { environment: extra.environment } : {}),
      ...(extra.poolSizes ? { poolSizes: extra.poolSizes } : {}),
      groupKey: extra.group ?? "g1",
      connectionName: extra.name ?? "pg",
      reuse: extra.reuse ?? true,
      // reuse: false here stands for a transaction-mode pooler.
      ...(extra.reuse === false ? { loginRateExempt: true } : {}),
      driver,
   });
}

/** A DuckDB attach's reservation member: a build's on connection `name`, or a long-lived one under DuckDB connection `name`. */
function attachMember(
   broker: SessionBroker,
   driver: SessionDriver<FakeSession>,
   kind: "build" | "long-lived",
   name = "pg",
   environment?: string,
) {
   return broker.register<FakeSession>({
      groupKey: "duckdb-attach",
      connectionName: name,
      ...(environment ? { environment } : {}),
      reuse: false,
      driver,
      attach: kind,
   });
}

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
      const m = member(
         new SessionBroker(limits({ queryPoolSize: 2 })),
         f.driver,
      );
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
         new SessionBroker(limits({ queryPoolSize: 1, waitMs: 50 })),
         f.driver,
      );
      const held = await m.acquire("query", "q");
      const err = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(err.pool).toMatchObject({
         connection: "pg",
         class: "query",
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
         new SessionBroker(limits({ queryPoolSize: 1, queueMax: 1 })),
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

   it("closes another connection's idle session to make room under sessions.total", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ total: 1 }));
      const a = member(broker, f.driver, { group: "ga", name: "a" });
      const b = member(broker, f.driver, { group: "gb", name: "b" });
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
            limits({ loginsPerSecond: 20, loginBurst: 2, queryPoolSize: 10 }),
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
         limits({ queryPoolSize: 5, waitMs: 30 }),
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
      expect(sessionTotals(broker)[0]).toMatchObject({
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
      expect(sessionTotals(broker)[0]).toMatchObject({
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

   it("leaves a cancelled statement's session open for a round trip, so the statement can answer the cancel", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits(), undefined, undefined, { roundTripMs: 40 }),
         f.driver,
      );
      const controller = new AbortController();
      const lease = await withSessionScope({ signal: controller.signal }, () =>
         m.acquire("query", "q"),
      );
      controller.abort();
      await tick();
      // The cancel is sent; the statement's error is still on its way.
      expect(f.cancelled).toEqual([lease.session.id]);
      expect(lease.session.closed).toBe(false);
      // It answers, and gives its session back: destroyed then, never reused.
      lease.release(true);
      expect(lease.session.closed).toBe(true);
      m.close();
   });

   it("closes a cancelled statement's session when the statement does not answer within a round trip", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits(), undefined, undefined, { roundTripMs: 20 }),
         f.driver,
      );
      const controller = new AbortController();
      const lease = await withSessionScope({ signal: controller.signal }, () =>
         m.acquire("query", "q"),
      );
      controller.abort();
      await tick();
      expect(lease.session.closed).toBe(false);
      await new Promise((r) => setTimeout(r, 60));
      expect(lease.session.closed).toBe(true);
      lease.release();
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
         .withLease("query", "lock", () => m.acquire("query", "q"))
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

   it("forgets a connection whose last member left while its login failed", async () => {
      const f = fakeDriver();
      let fail: (e: Error) => void = () => undefined;
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () => new Promise<never>((_, reject) => (fail = reject)),
      };
      const broker = new SessionBroker(limits({ waitMs: 1_000 }));
      const m = member(broker, driver, { name: "gone" });
      const pending = m.acquire("query", "q").catch(() => undefined);
      await tick();
      await m.close();
      fail(new Error("connect ECONNREFUSED"));
      await pending;
      await tick();
      expect(sessionTotals(broker)).toEqual([]);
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
         limits({ queryPoolSize: 1, queueMax: 0, waitMs: 2_000 }),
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

   it("closes no idle session for a reservation that could not fit anyway", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 10, total: 6, waitMs: 50 }),
      );
      // Another connection holds four of the server's six.
      const other = member(broker, f.driver, { name: "other" });
      const elsewhere = await Promise.all(
         [1, 2, 3, 4].map(() => other.acquire("query", "q")),
      );
      const m = member(broker, f.driver);
      const held = await Promise.all([1, 2].map(() => m.acquire("query", "q")));
      held.pop()!.release();
      await tick();
      const opened = f.opened.length;
      // A long-lived attach of two hosts: more than the server's total has
      // room for, even with this connection's idle session closed.
      const duck = attachMember(broker, f.driver, "long-lived", "duck");
      const refused = await duck.reserve("query", 2, "attach").catch((e) => e);
      expect(refused).toBeInstanceOf(SessionsCapTooSmallError);
      await duck.close();
      // The idle session is still there for a statement to reuse.
      const reused = await m.acquire("query", "q");
      expect(f.opened).toHaveLength(opened);
      reused.release();
      for (const l of [...held, ...elsewhere]) l.release();
      await m.close();
      await other.close();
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

   it("serves a cold connection at once with queueMax 0", async () => {
      const f = fakeDriver();
      const broker0 = new SessionBroker(limits({ queueMax: 0 }));
      const m = member(broker0, f.driver);
      const lease = await m.acquire("query", "q");
      lease.release();
      const attach = attachMember(broker0, f.driver, "build");
      const reserved = await attach.reserve("build", 1, "attach");
      reserved.release();
      await attach.close();
      await m.close();
   });

   it("refuses a closed connection's waiting statements, and closes once its leases are back", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ queryPoolSize: 1 })),
         f.driver,
      );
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
      expect(sessionTotals(broker)[0]).toMatchObject({ open: 1, inUse: 0 });
      await m.close();
   });

   it("closes a session given back at an idle time of 0, even with a caller waiting", async () => {
      const f = fakeDriver();
      const m = member(
         new SessionBroker(limits({ queryPoolSize: 1, idleMs: 0 })),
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

   it("tries a held caller's login again as the cool-down ends, though a login meanwhile raised the breaker", async () => {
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
         limits({ queryPoolSize: 2, buildPoolSize: 1, waitMs: 2_000 }),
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
      expect(sessionTotals(broker)[0]).toMatchObject({ breaker: "open" });
      // The first login succeeds and raises the breaker a step; its lease
      // stays out.
      letGo();
      const held = await first;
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
         limits({ queryPoolSize: 5, waitMs: 300, breaker: false }),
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
         limits({ queryPoolSize: 2, buildPoolSize: 1, waitMs: 50 }),
         "throw",
         undefined,
         { breakerCooldownMs: 200 },
      );
      const m = member(broker, f.driver);
      const held = [await m.acquire("query", "q")];
      refuse = true;
      await m.acquire("query", "q").catch(() => undefined);
      expect(sessionTotals(broker)[0]).toMatchObject({
         breaker: "open",
         capEffective: 1,
      });
      // One step per cool-down, never all at once: every cap seen on the
      // way back, sampled far more often than a cool-down, whenever the
      // timers happen to fire.
      const seen: number[] = [1];
      const until = Date.now() + 3_000;
      while (
         sessionTotals(broker)[0].breaker === "open" &&
         Date.now() < until
      ) {
         const cap = sessionTotals(broker)[0].capEffective;
         if (cap !== seen[seen.length - 1]) seen.push(cap);
         await new Promise((r) => setTimeout(r, 5));
      }
      const last = sessionTotals(broker)[0].capEffective;
      if (last !== seen[seen.length - 1]) seen.push(last);
      expect(seen).toEqual([1, 2, 3]);
      expect(sessionTotals(broker)[0].breaker).toBe("closed");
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
         expect(sessionTotals(broker)[0]).toMatchObject({ open: 1, inUse: 0 });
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
         expect(sessionTotals(broker)[0]).toMatchObject({ open: 0, inUse: 0 });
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
            limits({ waitMs: 30, queryPoolSize: 1 }),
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
            limits({ queryPoolSize: 1 }),
            "throw",
            undefined,
            quick,
         );
         const m = member(broker, driver);
         const err = await m.acquire("query", "q").catch((e) => e);
         expect(err).toBeInstanceOf(SessionLoginTimeoutError);
         expect(sessionTotals(broker)[0]).toMatchObject({ open: 0, inUse: 0 });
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
            limits({ queryPoolSize: 1 }),
            "throw",
            undefined,
            quick,
         );
         const m = member(broker, driver);
         const first = await m.acquire("query", "q");
         first.release();
         await new Promise((r) => setTimeout(r, 60));
         expect(first.session.closed).toBe(true);
         expect(sessionTotals(broker)[0]).toMatchObject({ open: 0 });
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
            limits({ queryPoolSize: 1, waitMs: 1_000 }),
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
            total: 1,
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
         new SessionBroker(limits({ queryPoolSize: 5, waitMs: 1_000 })),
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

   it("tries no login during the cool-down after a refusal", async () => {
      let refusals = 0;
      const f = fakeDriver({ refuse: () => (refusals++, true) });
      const broker = new SessionBroker(
         limits({ queryPoolSize: 5, waitMs: 200 }),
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
               queryPoolSize: 2,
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
         limits({ queryPoolSize: 5, waitMs: 2_000, queueMax: 0 }),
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

   it("fails a caller at once in the cool-down though a build's attach holds a session, which it cannot be lent", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ queryPoolSize: 5, buildPoolSize: 2, waitMs: 1_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      const m = member(broker, f.driver, { environment: "e" });
      const attach = attachMember(broker, f.driver, "build", "pg", "e");
      const reserved = await attach.reserve("build", 1, "attach");
      refuse = true;
      await m.acquire("query", "q").catch(() => undefined);
      const second = (await m
         .acquire("query", "q")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(second).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(second.pool).toMatchObject({ cause: "breaker", waitedMs: 0 });
      reserved.release();
      await attach.close();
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
         limits({ queryPoolSize: 5, waitMs: 5_000 }),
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
            limits({ queryPoolSize: 5, waitMs: 5_000 }),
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
         limits({ queryPoolSize: 5, waitMs: 2_000 }),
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
         limits({ queryPoolSize: 5, waitMs: 5_000 }),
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

   it("names who holds the connection's sessions, oldest first, never in the 503's pool", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 2, waitMs: 40 }),
      );
      const m = member(broker, f.driver);
      const attach = attachMember(broker, f.driver, "build");
      const report = await withSessionScope({ path: "report" }, () =>
         m.acquire("query", "q"),
      );
      await tick();
      const reservation = await attach.reserve("build", 1, "attach");
      const other = await m.acquire("query", "query");
      const { err, line } = await refusedLine(m);
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(err.pool).not.toHaveProperty("holders");
      expect(JSON.stringify(err.pool)).not.toContain("report");
      expect(line.holders).toEqual([
         {
            lane: "query",
            path: "report",
            connection: "pg",
            ageMs: expect.any(Number),
         },
         {
            lane: "build",
            path: "attach",
            connection: "pg",
            ageMs: expect.any(Number),
            reservation: true,
         },
         {
            lane: "query",
            path: "query",
            connection: "pg",
            ageMs: expect.any(Number),
         },
      ]);
      expect(line.holders[0].ageMs as number).toBeGreaterThan(
         line.holders[2].ageMs as number,
      );
      expect(line.holdersNotListed).toBeUndefined();
      // Given back, a session leaves the list.
      report.release();
      reservation.release();
      await tick();
      const held = await m.acquire("query", "query");
      const again = await refusedLine(m);
      expect(again.line.holders.map((h) => h.path)).toEqual(["query", "query"]);
      held.release();
      other.release();
      await attach.close();
      await m.close();
   });
});

describe("per-connection pools", () => {
   it("never delays one connection's query behind another connection's full query pool (a)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 2, waitMs: 2_000 }),
      );
      const a = member(broker, f.driver, { name: "a", group: "ga" });
      const b = member(broker, f.driver, { name: "b", group: "gb" });
      const full = [
         await a.acquire("query", "q"),
         await a.acquire("query", "q"),
      ];
      const waitingOnA = a.acquire("query", "q");
      const started = performance.now();
      const lb = await b.acquire("query", "q");
      expect(performance.now() - started).toBeLessThan(500);
      lb.release();
      for (const l of full) l.release();
      (await waitingOnA).release();
      await a.close();
      await b.close();
   });

   it("never delays a query behind its own connection's full build pool (b)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, buildPoolSize: 2, waitMs: 2_000 }),
      );
      const m = member(broker, f.driver);
      const builds = await withSessionScope({ lane: "build" }, () =>
         Promise.all([m.acquire("build", "b"), m.acquire("build", "b")]),
      );
      const queuedBuild = withSessionScope({ lane: "build" }, () =>
         m.acquire("build", "b"),
      );
      const started = performance.now();
      const query = await m.acquire("query", "q");
      expect(performance.now() - started).toBeLessThan(500);
      query.release();
      for (const l of builds) l.release();
      (await queuedBuild).release();
      await m.close();
   });

   it("trips one connection's breaker and leaves another to the same database unchanged (c)", async () => {
      let refuseA = false;
      const fa = fakeDriver({ refuse: () => refuseA });
      const fb = fakeDriver();
      const broker = new SessionBroker(
         limits({ waitMs: 50 }),
         "throw",
         undefined,
         { breakerCooldownMs: 10_000 },
      );
      const a = member(broker, fa.driver, { name: "a", group: "ga" });
      const b = member(broker, fb.driver, { name: "b", group: "gb" });
      const held = [
         await a.acquire("query", "q"),
         await a.acquire("query", "q"),
      ];
      refuseA = true;
      await a.acquire("query", "q").catch(() => undefined);
      const [sa, sb] = sessionTotals(broker);
      expect(sa).toMatchObject({
         connections: [{ connection: "a" }],
         breaker: "open",
      });
      expect(sb).toMatchObject({
         connections: [{ connection: "b" }],
         breaker: "closed",
         capEffective: 7,
      });
      const lb = await Promise.all(
         [1, 2, 3].map(() => b.acquire("query", "q")),
      );
      for (const l of [...lb, ...held]) l.release();
      await a.close();
      await b.close();
   });

   it("lowers a tripped connection's two pools in proportion, never past the cap together", () => {
      expect(breakerSplit(7, 4, 2)).toEqual({ query: 4, build: 2 });
      expect(breakerSplit(3, 4, 2)).toEqual({ query: 2, build: 1 });
      expect(breakerSplit(2, 4, 2)).toEqual({ query: 1, build: 1 });
      expect(breakerSplit(1, 4, 2)).toEqual({ query: 1, build: 0 });
      expect(breakerSplit(5, 4, 2)).toEqual({ query: 4, build: 1 });
      // A catalog connection carries no builds: its cap is all query's.
      expect(breakerSplit(2, 4, 0)).toEqual({ query: 2, build: 0 });
      for (let cap = 1; cap <= 8; cap++) {
         const { query, build } = breakerSplit(cap, 4, 2);
         expect(query + build).toBeLessThanOrEqual(Math.max(1, cap));
         expect(query).toBeGreaterThanOrEqual(1);
      }
   });

   it("holds both pools of a tripped connection to the lowered cap together", async () => {
      let refuse = false;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ queryPoolSize: 4, buildPoolSize: 2, waitMs: 40 }),
         "throw",
         undefined,
         { breakerCooldownMs: 10_000 },
      );
      const m = member(broker, f.driver);
      const queries = await Promise.all(
         [1, 2, 3, 4].map(() => m.acquire("query", "q")),
      );
      refuse = true;
      await withSessionScope({ lane: "build" }, () =>
         m.acquire("build", "b"),
      ).catch(() => undefined);
      // Four open: the breaker's cap is 3, query 2 and build 1.
      expect(broker.connectionStatus()[0].sessions).toMatchObject({
         query: { sizeEffective: 2 },
         build: { sizeEffective: 1 },
         breaker: "open",
      });
      refuse = false;
      for (const l of queries) l.release();
      await tick();
      // Only 3 statement sessions are kept.
      expect(f.open()).toBeLessThanOrEqual(3);
      await m.close();
   });

   it("never lends past a pool's size, a build's attach and its statement included (d)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 2, buildPoolSize: 2, waitMs: 40 }),
      );
      const m = member(broker, f.driver);
      const q = [await m.acquire("query", "q"), await m.acquire("query", "q")];
      const third = await m.acquire("query", "q").catch((e) => e);
      expect((third as ConnectionPoolExhaustedError).pool).toMatchObject({
         class: "query",
         cap: 2,
         cause: "cap",
      });
      // A build's attach takes its own slot and its statement's: the pool is full.
      const attach = attachMember(broker, f.driver, "build");
      const reservations = new Map();
      const held = await withSessionScope(
         { lane: "build", reservations },
         async () => {
            const r = await attach.reserve("build", 1, "attach");
            reservations.set(r.key, r.grant);
            return r;
         },
      );
      const plainBuild = await withSessionScope({ lane: "build" }, () =>
         m.acquire("build", "b"),
      ).catch((e) => e);
      expect((plainBuild as ConnectionPoolExhaustedError).pool?.cause).toBe(
         "cap",
      );
      // The build's own statement runs in the slot its attach held, and only one.
      const own = await withSessionScope({ lane: "build", reservations }, () =>
         m.acquire("build", "b"),
      );
      const second = await withSessionScope(
         { lane: "build", reservations },
         () => m.acquire("build", "b"),
      ).catch((e) => e);
      expect(second).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(broker.connectionStatus()[0].sessions.build.inUse).toBe(2);
      own.release();
      held.release();
      for (const l of q) l.release();
      await attach.close();
      await m.close();
   });

   it("runs one federated build at build 2, holding 2; a second waits and then runs, touching no other connection (i)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ waitMs: 2_000 }));
      const m = member(broker, f.driver);
      const other = member(broker, f.driver, { name: "other", group: "go" });
      const first = attachMember(broker, f.driver, "build");
      const second = attachMember(broker, f.driver, "build");
      const r1 = await first.reserve("build", 1, "attach");
      expect(
         broker.connectionStatus().find((c) => c.connection === "pg")!.sessions
            .build,
      ).toMatchObject({ inUse: 2, size: 2 });
      let ran = false;
      const r2 = second.reserve("build", 1, "attach").then((r) => {
         ran = true;
         return r;
      });
      await tick();
      expect(ran).toBe(false);
      // The other connection's build pool is untouched.
      const otherAttach = attachMember(broker, f.driver, "build", "other");
      const ro = await otherAttach.reserve("build", 1, "attach");
      ro.release();
      r1.release();
      (await r2).release();
      expect(ran).toBe(true);
      for (const x of [first, second, otherAttach]) await x.close();
      await m.close();
      await other.close();
   });

   it("keeps a build's attach and its own statement in the one build pool when the attach arrives before the connection (i)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ waitMs: 40 }));
      // Cold: the build's attach registers before the connection's member.
      const attach = attachMember(broker, f.driver, "build");
      const reservations = new Map();
      const held = await attach.reserve("build", 1, "attach");
      reservations.set(held.key, held.grant);
      const pg = member(broker, f.driver);
      const own = await withSessionScope({ lane: "build", reservations }, () =>
         pg.acquire("build", "b"),
      );
      const build = broker.connectionStatus()[0].sessions.build;
      expect(build).toMatchObject({ inUse: 2, size: 2 });
      // The pool is full: another build's statement waits, and is refused.
      const other = await withSessionScope({ lane: "build" }, () =>
         pg.acquire("build", "b"),
      ).catch((e) => e);
      expect(other).toBeInstanceOf(ConnectionPoolExhaustedError);
      own.release();
      held.release();
      await attach.close();
      await pg.close();
   });

   it("keeps a connection's sessions within its pools while a build's attach holds its reservation", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, buildPoolSize: 2, waitMs: 40 }),
      );
      const pg = member(broker, f.driver, { environment: "e" });
      const q = await pg.acquire("query", "q");
      // Two build sessions, used and given back: idle.
      const builds = [
         await withSessionScope({ lane: "build" }, () =>
            pg.acquire("build", "b"),
         ),
         await withSessionScope({ lane: "build" }, () =>
            pg.acquire("build", "b"),
         ),
      ];
      for (const b of builds) b.release();
      await tick();
      expect(broker.connectionStatus()[0].sessions.query.open).toBe(3);
      // The attach's session closes an idle build session: 1 + 2, not 4.
      const attach = attachMember(broker, f.driver, "build", "pg", "e");
      const reserved = await attach.reserve("build", 1, "attach");
      expect(broker.connectionStatus()[0].sessions.query.open).toBe(3);
      reserved.release();
      q.release();
      await attach.close();
      await pg.close();
   });

   it("waits for a resetting session rather than open a build's attach past the pools", async () => {
      const f = fakeDriver();
      // Resets are held until the test lets them finish.
      const pending: (() => void)[] = [];
      f.driver.reset = () =>
         new Promise<void>((resolve) => pending.push(() => resolve()));
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, buildPoolSize: 2, waitMs: 2_000 }),
      );
      const pg = member(broker, f.driver, { environment: "e" });
      const q = await pg.acquire("query", "q");
      const builds = [
         await withSessionScope({ lane: "build" }, () =>
            pg.acquire("build", "b"),
         ),
         await withSessionScope({ lane: "build" }, () =>
            pg.acquire("build", "b"),
         ),
      ];
      // Given back, the two build sessions are resetting: open, not idle.
      for (const b of builds) b.release();
      await tick();
      expect(pending).toHaveLength(2);
      expect(broker.connectionStatus()[0].sessions.query.open).toBe(3);
      const attach = attachMember(broker, f.driver, "build", "pg", "e");
      let reserved: { release(): void } | undefined;
      const reserving = attach.reserve("build", 1, "attach").then((r) => {
         reserved = r;
         return r;
      });
      await tick();
      // Not admitted while it would make 4 sessions of a 1 + 2 connection.
      expect(reserved).toBeUndefined();
      expect(broker.connectionStatus()[0].sessions.query.open).toBe(3);
      // A reset finishes: its session is idle, closed for the attach's.
      pending.shift()!();
      await reserving;
      expect(broker.connectionStatus()[0].sessions.query.open).toBe(3);
      for (const done of pending) done();
      reserved!.release();
      q.release();
      await attach.close();
      await pg.close();
   });

   it("refuses a federated build at once at build 1, with a pool-size finding (i)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ buildPoolSize: 1, waitMs: 2_000 }),
      );
      const pg = member(broker, f.driver, { environment: "e" });
      const attach = attachMember(broker, f.driver, "build", "pg", "e");
      const started = performance.now();
      const refused = await attach
         .reserve("build", 1, "attach")
         .catch((e) => e);
      expect(performance.now() - started).toBeLessThan(500);
      expect(refused).toBeInstanceOf(SessionsCapTooSmallError);
      expect((refused as Error).message).toContain("build pool holds 1");
      expect(broker.refusalsFor("e")).toEqual([
         expect.objectContaining({
            code: "sessions-cap-too-small",
            connection: "pg",
            cap: 1,
         }),
      ]);
      await attach.close();
      await pg.close();
   });

   it("drops a refused federated build's finding when its connection is removed, not when it is replaced", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ buildPoolSize: 1 }));
      const pg = member(broker, f.driver, { environment: "e" });
      const attach = attachMember(broker, f.driver, "build", "pg", "e");
      await attach.reserve("build", 1, "attach").catch(() => undefined);
      await attach.close();
      expect(broker.refusalsFor("e")).toHaveLength(1);
      // Replaced: the new member registers before the old one closes.
      const next = member(broker, f.driver, { environment: "e" });
      await pg.close();
      expect(broker.refusalsFor("e")).toHaveLength(1);
      // Removed: its finding and its entry leave /status.
      await next.close();
      expect(broker.refusalsFor("e")).toEqual([]);
      expect(broker.connectionStatus()).toEqual([]);
   });

   it("keeps a DuckDB connection's long-lived attach out of every Postgres connection's pools (i)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, waitMs: 40 }),
      );
      const pg = member(broker, f.driver);
      const duck = attachMember(broker, f.driver, "long-lived", "duck", "e");
      const r = await duck.reserve("query", 1, "attach");
      // The Postgres connection's one query session is still free.
      const q = await pg.acquire("query", "q");
      q.release();
      expect(
         broker.connectionStatus().find((c) => c.connection === "duck"),
      ).toMatchObject({ environment: "e", sessions: { query: { open: 1 } } });
      r.release();
      await duck.close();
      await pg.close();
   });

   it("shows a refused long-lived attach under its DuckDB connection, and drops it with the connection (i)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits({ total: 1, waitMs: 40 }));
      const pg = member(broker, f.driver);
      const held = await pg.acquire("query", "q");
      const duck = attachMember(broker, f.driver, "long-lived", "duck", "e");
      const refused = await duck.reserve("query", 1, "attach").catch((e) => e);
      expect(refused).toBeInstanceOf(SessionsCapTooSmallError);
      await duck.close();
      const entry = () =>
         broker.connectionStatus().find((c) => c.connection === "duck");
      expect(entry()?.sessions.findings).toEqual([
         expect.objectContaining({
            code: "sessions-cap-too-small",
            environment: "e",
            connection: "duck",
         }),
      ]);
      broker.forgetRefusedAttaches("duck", "e");
      expect(entry()).toBeUndefined();
      held.release();
      await pg.close();
   });
});

describe("the catalog connection", () => {
   it("serves catalog reads while the connection's query and build pools are full", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, buildPoolSize: 1, waitMs: 2_000 }),
      );
      const user = member(broker, f.driver);
      const catalog = member(broker, f.driver, { role: "catalog" });
      const q = await user.acquire("query", "q");
      const b = await withSessionScope({ lane: "build" }, () =>
         user.acquire("build", "b"),
      );
      const started = performance.now();
      const read = await withSessionScope(
         { lane: "metadata", path: "schema" },
         () => catalog.acquire("metadata", "schema"),
      );
      expect(performance.now() - started).toBeLessThan(500);
      // Lent with the catalog settings.
      expect(read.session.lanes).toEqual(["metadata"]);
      // Its own pool, its own size.
      expect(
         broker.connectionStatus()[0].sessions.catalog?.query,
      ).toMatchObject({
         inUse: 1,
         size: 1,
      });
      for (const l of [read, q, b]) l.release();
      await user.close();
      await catalog.close();
   });

   it("throws when a catalog read reaches a user connection's pool (k)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits());
      const user = member(broker, f.driver);
      const err = await withSessionScope({ lane: "metadata" }, () =>
         user.acquire("build", "b"),
      ).catch((e) => e);
      expect(err).toBeInstanceOf(CatalogReadOnUserPoolError);
      const direct = await user.acquire("metadata", "schema").catch((e) => e);
      expect(direct).toBeInstanceOf(CatalogReadOnUserPoolError);
      await user.close();
   });
});

describe("connection identity across an edit", () => {
   it("keeps the pools when an edit keeps the group: sessions do not double (g)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 2, waitMs: 40 }),
      );
      const old = member(broker, f.driver);
      const lease = await old.acquire("query", "q");
      lease.release();
      await tick();
      const next = member(broker, f.driver);
      const closing = old.close();
      const a = await next.acquire("query", "q");
      // The idle session carried over: no second login.
      expect(f.opened).toHaveLength(1);
      const b = await next.acquire("query", "q");
      const c = await next.acquire("query", "q").catch((e) => e);
      expect(c).toBeInstanceOf(ConnectionPoolExhaustedError);
      a.release();
      b.release();
      await closing;
      await next.close();
   });

   it("opens full pools for an edit that changes the group, the old generation draining uncancelled, at most twice the sizes (g)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 2, buildPoolSize: 2, waitMs: 2_000 }),
      );
      const old = member(broker, f.driver, { group: "before" });
      const oldCatalog = member(broker, f.driver, {
         group: "before",
         role: "catalog",
      });
      const busy = [
         await old.acquire("query", "q"),
         await old.acquire("query", "q"),
         await withSessionScope({ lane: "build" }, () =>
            old.acquire("build", "b"),
         ),
         await withSessionScope({ lane: "build" }, () =>
            old.acquire("build", "b"),
         ),
         await oldCatalog.acquire("metadata", "schema"),
         await oldCatalog.acquire("metadata", "schema"),
      ];
      // The edit: a rotated password, a new group.
      const next = member(broker, f.driver, { group: "after" });
      const nextCatalog = member(broker, f.driver, {
         group: "after",
         role: "catalog",
      });
      const closing = Promise.all([old.close(), oldCatalog.close()]);
      const started = performance.now();
      const fresh = await Promise.all([
         nextCatalog.acquire("metadata", "schema"),
         next.acquire("query", "q"),
         withSessionScope({ lane: "build" }, () => next.acquire("build", "b")),
      ]);
      expect(performance.now() - started).toBeLessThan(500);
      const more = [
         await next.acquire("query", "q"),
         await withSessionScope({ lane: "build" }, () =>
            next.acquire("build", "b"),
         ),
         await nextCatalog.acquire("metadata", "schema"),
      ];
      const s = broker.connectionStatus()[0].sessions;
      // Twice the sizes while the old generation drains, never more.
      expect(s.query.inUse).toBe(4);
      expect(s.build.inUse).toBe(4);
      expect(s.catalog?.query.inUse).toBe(4);
      const over = await next.acquire("query", "q").catch((e) => e);
      expect(over).toBeInstanceOf(ConnectionPoolExhaustedError);
      // The old statements finish: none was cancelled.
      expect(busy.every((l) => !l.cancelled)).toBe(true);
      expect(f.cancelled).toEqual([]);
      for (const l of busy) l.release();
      await closing;
      await tick();
      const after = broker.connectionStatus()[0].sessions;
      expect(after.query.inUse).toBe(2);
      expect(after.build.inUse).toBe(2);
      // The old generation's sessions closed as they came back.
      expect(after.query.open).toBeLessThanOrEqual(4);
      for (const l of [...fresh, ...more]) l.release();
      await next.close();
      await nextCatalog.close();
   });

   it("holds a second edit during a drain to twice the sizes (g)", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, waitMs: 40 }),
      );
      const first = member(broker, f.driver, { group: "g1" });
      const a = await first.acquire("query", "q");
      const second = member(broker, f.driver, { group: "g2" });
      void first.close();
      const b = await second.acquire("query", "q");
      const third = member(broker, f.driver, { group: "g3" });
      void second.close();
      const c = await third.acquire("query", "q").catch((e) => e);
      expect(c).toBeInstanceOf(ConnectionPoolExhaustedError);
      a.release();
      await tick();
      const d = await third.acquire("query", "q");
      for (const l of [b, d]) l.release();
      await third.close();
   });
});

describe("connection tests on the catalog connection's login token (phase 3)", () => {
   const probeOf = (
      broker: SessionBroker,
      driver: SessionDriver<FakeSession>,
      n: number,
      name = "pg",
   ) =>
      // Never reused, but not behind a pooler: it takes a token.
      broker.register<FakeSession>({
         groupKey: `probe:${n}`,
         connectionName: name,
         reuse: false,
         probe: true,
         driver,
      });

   it("leaves a catalog read room while tests on the same catalog connection hold sessions", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, waitMs: 40, queueMax: 0 }),
      );
      const catalog = member(broker, f.driver, { role: "catalog" });
      const probes = [
         probeOf(broker, f.driver, 1),
         probeOf(broker, f.driver, 2),
      ];
      const tests = await Promise.all(
         probes.map((p) =>
            withSessionScope({ lane: "metadata", path: "test" }, () =>
               p.acquire("metadata", "test"),
            ),
         ),
      );
      // Two tests' sessions count toward no pool's drain bound.
      const read = await catalog.acquire("metadata", "schema");
      read.release();
      for (const t of tests) t.release();
      for (const p of probes) await p.close();
      await catalog.close();
   });

   it("logs in on the catalog connection's login token, never the connection's own, and holds no pool slot", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({
            queryPoolSize: 1,
            buildPoolSize: 1,
            loginsPerSecond: 0.001,
            loginBurst: 1,
            waitMs: 2_000,
         }),
      );
      const live = member(broker, f.driver);
      const catalog = member(broker, f.driver, { role: "catalog" });
      // The connection's one token, spent, and its query pool full.
      const held = await live.acquire("query", "q");
      const probe = probeOf(broker, f.driver, 1);
      const started = performance.now();
      const lease = await withSessionScope(
         { lane: "metadata", path: "test" },
         () => probe.acquire("metadata", "test"),
      );
      expect(performance.now() - started).toBeLessThan(500);
      // A fresh login, closed after its statement.
      expect(lease.session.lanes).toEqual([]);
      lease.release();
      held.release();
      await probe.close();
      await live.close();
      await catalog.close();
   });

   it("is refused at once, with the cool-down left, while the catalog connection's breaker holds logins", async () => {
      let refuse = true;
      const f = fakeDriver({ refuse: () => refuse });
      const broker = new SessionBroker(
         limits({ waitMs: 5_000 }),
         "throw",
         undefined,
         { breakerCooldownMs: 3_000 },
      );
      const catalog = member(broker, f.driver, { role: "catalog" });
      await catalog.acquire("metadata", "schema").catch(() => undefined);
      refuse = false;
      const probe = probeOf(broker, f.driver, 3);
      const started = performance.now();
      const refused = (await probe
         .acquire("metadata", "test")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(performance.now() - started).toBeLessThan(500);
      expect(refused.pool?.cause).toBe("breaker");
      expect(refused.retryAfterSeconds).toBe(3);
      await probe.close();
      await catalog.close();
   });

   it("is refused at once with login_rate when the catalog connection's bucket is empty", async () => {
      let clock = 0;
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ loginsPerSecond: 1, loginBurst: 1, waitMs: 5_000 }),
         "throw",
         () => clock,
      );
      const catalog = member(broker, f.driver, { role: "catalog" });
      // The catalog connection's one token, spent on its own login.
      (await catalog.acquire("metadata", "schema")).release();
      const probe = probeOf(broker, f.driver, 2);
      const started = performance.now();
      const refused = (await probe
         .acquire("metadata", "test")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(performance.now() - started).toBeLessThan(500);
      expect(refused).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(refused.pool).toMatchObject({ cause: "login_rate", waitedMs: 0 });
      clock += 2_000;
      await probe.close();
      await catalog.close();
   });

   it("opens at most the bucket's burst for N tests at once", async () => {
      const f = fakeDriver();
      const slow: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () =>
            new Promise((r) => setTimeout(() => r(f.driver.open()), 50)),
      };
      const broker = new SessionBroker(
         limits({ loginsPerSecond: 0.001, loginBurst: 3, waitMs: 2_000 }),
      );
      const catalog = member(broker, f.driver, { role: "catalog" });
      const probes = Array.from({ length: 8 }, (_, i) =>
         probeOf(broker, slow, 10 + i),
      );
      const results = await Promise.all(
         probes.map((p) => p.acquire("metadata", "test").catch((e) => e)),
      );
      const served = results.filter((r) => !(r instanceof Error));
      expect(served).toHaveLength(3);
      expect(
         results.filter(
            (r) =>
               (r as ConnectionPoolExhaustedError).pool?.cause === "login_rate",
         ),
      ).toHaveLength(5);
      for (const l of served) (l as { release(): void }).release();
      for (const p of probes) await p.close();
      await catalog.close();
   });

   it("gives a draft connection's test a throwaway catalog connection with its own bucket", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ loginsPerSecond: 0.001, loginBurst: 1, waitMs: 2_000 }),
      );
      // Two drafts of one name: each its own bucket of one.
      const a = probeOf(broker, f.driver, 30, "draft");
      const b = probeOf(broker, f.driver, 31, "draft");
      const la = await a.acquire("metadata", "test");
      const lb = await b.acquire("metadata", "test");
      // Never listed in /status: it is no connection's.
      expect(
         broker.connectionStatus().some((c) => c.connection === "draft"),
      ).toBe(false);
      la.release();
      lb.release();
      await a.close();
      await b.close();
   });
});

describe("a catalog read's wait (phase 2)", () => {
   it("waits for a session until its caller's deadline, past sessions.waitMs, and an interactive read still answers at waitMs", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, waitMs: 50 }),
      );
      const catalog = member(broker, f.driver, { role: "catalog" });
      const held = await catalog.acquire("metadata", "schema");
      setTimeout(() => held.release(), 200);
      const started = performance.now();
      const read = await withSessionWaitDeadline(1_000, () =>
         catalog.acquire("metadata", "bind"),
      );
      expect(performance.now() - started).toBeGreaterThanOrEqual(150);
      const interactive = await catalog
         .acquire("metadata", "schema")
         .catch((e) => e);
      expect((interactive as ConnectionPoolExhaustedError).pool).toMatchObject({
         catalogConnection: true,
         cause: "cap",
      });
      expect(
         (interactive as ConnectionPoolExhaustedError).pool!.waitedMs,
      ).toBeLessThan(500);
      read.release();
      await catalog.close();
   });

   it("names its caller's deadline, not sessions.waitMs, when a login outlasts it", async () => {
      const f = fakeDriver();
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () => new Promise<FakeSession>(() => undefined),
      };
      const broker = new SessionBroker(limits({ waitMs: 5_000 }));
      const catalog = member(broker, driver, { role: "catalog" });
      const err = await withSessionWaitDeadline(40, () =>
         catalog.acquire("metadata", "bind"),
      ).catch((e) => e);
      expect(err).toBeInstanceOf(SessionLoginTimeoutError);
      expect((err as Error).message).toMatch(/\(its caller's deadline\)$/);
      expect(isTransientDatabaseMessage((err as Error).message)).toBe(true);
      await catalog.close();
   });

   it("answers a login that outlasts its own bound before the caller's deadline as a login timeout", async () => {
      // The connect answers, then a setup that never does: the login's own
      // bound ends it, long before the bind's deadline.
      const f = fakeDriver();
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         open: () => new Promise<FakeSession>(() => undefined),
      };
      const broker = new SessionBroker(
         limits({ waitMs: 20 }),
         "throw",
         undefined,
         { loginMs: 40 },
      );
      const catalog = member(broker, driver, { role: "catalog" });
      const err = await withSessionWaitDeadline(5_000, () =>
         catalog.acquire("metadata", "bind"),
      ).catch((e) => e);
      expect(err).toBeInstanceOf(SessionLoginTimeoutError);
      expect((err as Error).message).toMatch(/\(its login timeout\)$/);
      expect(isTransientDatabaseMessage((err as Error).message)).toBe(true);
      const answer = internalErrorToHttpError(err, { log: false });
      expect(answer.status).toBe(502);
      expect(answer.json.reason).toBe("CONNECTION_FAILED");
      await catalog.close();
   });

   it("stops waiting at its own deadline when that comes before sessions.waitMs", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ queryPoolSize: 1, waitMs: 5_000 }),
      );
      const catalog = member(broker, f.driver, { role: "catalog" });
      const held = await catalog.acquire("metadata", "schema");
      const started = performance.now();
      const err = await withSessionWaitDeadline(60, () =>
         catalog.acquire("metadata", "bind"),
      ).catch((e) => e);
      expect(err).toBeInstanceOf(ConnectionPoolExhaustedError);
      expect(performance.now() - started).toBeLessThan(1_000);
      held.release();
      await catalog.close();
   });
});

describe("a declared connection's sizes", () => {
   it("reports its own pool sizes in /status before it opens a session", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(limits());
      const declared = broker.register<FakeSession>({
         groupKey: "declared",
         connectionName: "tunnelled",
         environment: "e",
         reuse: false,
         declared: true,
         poolSizes: { query: 7, build: 3 },
         driver: f.driver,
      });
      expect(broker.connectionStatus()[0].sessions).toMatchObject({
         query: { size: 7, sizeEffective: 7, open: 0 },
         build: { size: 3, sizeEffective: 3 },
      });
      expect(f.opened).toHaveLength(0);
      await declared.close();
   });
});

describe("the session gauges", () => {
   it("sums two environments' connections of one name into one series, as their labels carry no environment", () => {
      const reading = (inUse: number): metrics.DatabaseGaugeReading => ({
         connection: "pg",
         catalog: false,
         open: inUse,
         pools: [
            {
               class: "query",
               inUse,
               waiting: 1,
               capEffective: 4,
            },
         ],
      });
      expect(metrics.mergedGaugeReadings([reading(1), reading(2)])).toEqual([
         {
            connection: "pg",
            catalog: false,
            open: 3,
            pools: [
               {
                  class: "query",
                  inUse: 3,
                  waiting: 2,
                  capEffective: 8,
               },
            ],
         },
      ]);
   });
});

describe("a wait-only abort (waitSignal, #2786)", () => {
   it("ends a build's queued wait when its run stops, and cancels nothing lent", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ buildPoolSize: 1, waitMs: 5_000 }),
      );
      const m = member(broker, f.driver);
      const run = new AbortController();
      const scope = { lane: "build" as const, waitSignal: run.signal };
      // Its own statement, lent a session; another queued behind it.
      const lent = await withSessionScope(scope, () => m.acquire("build", "b"));
      const queued = withSessionScope(scope, () =>
         m.acquire("build", "b"),
      ).catch((e) => e);
      await tick();
      const started = performance.now();
      run.abort(new Error("the run was stopped"));
      const err = await queued;
      expect(performance.now() - started).toBeLessThan(500);
      expect((err as Error).message).toBe("the run was stopped");
      // The statement already lent a session is never cancelled.
      await tick();
      expect(f.cancelled).toEqual([]);
      expect(lent.cancelled).toBe(false);
      lent.release();
      await m.close();
   });

   it("gives back the session of a login the stop abandoned, and serves the next caller", async () => {
      const f = fakeDriver();
      let finishLogin: (() => void) | undefined;
      const driver: SessionDriver<FakeSession> = {
         ...f.driver,
         open: async () => {
            await new Promise<void>((r) => (finishLogin = r));
            return f.driver.open();
         },
      };
      const broker = new SessionBroker(
         limits({ buildPoolSize: 1, waitMs: 5_000 }),
      );
      const m = member(broker, driver);
      const run = new AbortController();
      const asked = withSessionScope(
         { lane: "build", waitSignal: run.signal },
         () => m.acquire("build", "b"),
      ).catch((e) => e);
      await tick();
      expect(finishLogin).toBeDefined();
      run.abort(new Error("stopped"));
      expect(((await asked) as Error).message).toBe("stopped");
      finishLogin!();
      const next = withSessionScope({ lane: "build" }, () =>
         m.acquire("build", "next"),
      );
      await tick();
      finishLogin?.();
      const lease = await next;
      expect(lease.cancelled).toBe(false);
      lease.release();
      await m.close();
   });

   it("lets a statement that asks after the stop wait as before, so a stopped build's cleanup gets its session", async () => {
      const f = fakeDriver();
      const broker = new SessionBroker(
         limits({ buildPoolSize: 1, waitMs: 5_000 }),
      );
      const m = member(broker, f.driver);
      const run = new AbortController();
      run.abort();
      const scope = { lane: "build" as const, waitSignal: run.signal };
      const held = await withSessionScope({ lane: "build" }, () =>
         m.acquire("build", "other"),
      );
      setTimeout(() => held.release(), 50);
      const cleanup = await withSessionScope(scope, () =>
         m.acquire("build", "drop"),
      );
      expect(cleanup.cancelled).toBe(false);
      cleanup.release();
      await m.close();
   });
});
