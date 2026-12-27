// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the facade's unread-table retry
 * (`PackageMaterialization.scheduleUnreadRetry` / `retryUnread`): a bound
 * database table whose columns the bind could not read is read again with
 * backoff, until it reads, a bind replaces it, the package is released, or the
 * attempts run out. Driven through the facade's public surface with fake
 * timers, a fake owner and a fake Postgres connection, so the extraction of an
 * `UnreadRetry` collaborator must leave every case here as it is.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   jest,
   spyOn,
} from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import type { FreshnessManifest, ObservedColumns } from "./domain/types";
import { PackageMaterialization } from "./package_materialization";
import { contractFor } from "../../test_helpers/contract_fixture";
import { logger } from "../../logger";
import { ConnectionPoolExhaustedError } from "../../errors";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";

const ADDRESS = "build-orders";

/** The database entry for the plan's one source (makeBuildPlan's). */
const entries = (): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName: "public.orders_t",
         contract: contractFor(),
         connectionName: "duckdb",
         schema: [{ name: "id", type: "INTEGER" }],
      },
   }) as unknown as FreshnessManifest;

const unread = (): ReadonlyMap<string, ObservedColumns> =>
   new Map([[ADDRESS, { unread: "catalog_query_failed" as const }]]);
const read = (): ReadonlyMap<string, ObservedColumns> =>
   new Map([
      [
         ADDRESS,
         { dialect: "postgres", columns: [{ name: "id", type: "INTEGER" }] },
      ],
   ]);

/**
 * A facade over the one-source plan, whose connection's catalog read fails
 * until `readable` is set, or waits on `hold` when one is given. It fails on
 * a transient database error (a session lost), unless `permanent` is set.
 */
async function facade(models: () => Map<string, unknown> = () => new Map()) {
   const state = {
      reads: 0,
      readable: false,
      /** Every read is turned away by the session broker. */
      busy: false,
      /** The read fails for a reason of its own, which reading again repeats. */
      permanent: false,
      hold: undefined as Promise<void> | undefined,
   };
   const connection = {
      dialectName: "postgres",
      runSQL: async (sql: string) => {
         // Counts the column reads; the collation read beside each is not one.
         if (!sql.includes("attcollation")) state.reads++;
         if (state.hold) await state.hold;
         if (state.busy) {
            throw ConnectionPoolExhaustedError.forSessions({
               connection: "duckdb",
               class: "query",
               catalogConnection: true,
               cap: 3,
               inUse: 1,
               waiting: 1,
               waitedMs: 50,
               cause: "cap",
            });
         }
         if (!state.readable) {
            throw new Error(
               state.permanent
                  ? "the catalog read failed"
                  : "Connection terminated unexpectedly",
            );
         }
         return { rows: [{ key: ADDRESS, name: "id", type: "integer" }] };
      },
   };
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: models as never,
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () => connection as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
   await m.plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
   const pending = () =>
      (m.binding.databaseTableUnreadWarnings()[0]?.message ?? "").includes(
         "A retry is pending.",
      );
   return { m, state, pending };
}

/** Let a retry's read, and what it schedules after, run to the end. */
async function settle(): Promise<void> {
   for (let i = 0; i < 100; i++) await Promise.resolve();
}

/**
 * Advance the fake clock by `ms`, a second at a time, letting what fired
 * settle after each step. A retry arms the next only once its read settles,
 * and Bun 1.5's `advanceTimersByTime` fires only the timers armed when it is
 * called, so one jump would run a single retry of the chain.
 */
async function advance(ms: number): Promise<void> {
   for (let left = ms; left > 0; left -= 1_000) {
      jest.advanceTimersByTime(Math.min(left, 1_000));
      await settle();
   }
}

beforeEach(() => {
   jest.useFakeTimers();
});
afterEach(() => {
   jest.useRealTimers();
});

describe("the unread-table retry", () => {
   it("reads again with backoff (1s, doubling, capped at 60s), ten times at most", async () => {
      const { m, state, pending } = await facade();
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      expect(m.binding.hasUnreadDatabaseTables()).toBe(true);
      expect(pending()).toBe(true);
      const delays: number[] = [];
      let elapsed = 0;
      for (let step = 0; step < 600 && delays.length < 12; step++) {
         const before = state.reads;
         await advance(1000);
         elapsed += 1000;
         if (state.reads > before) {
            delays.push(elapsed);
            elapsed = 0;
         }
      }
      expect(delays).toEqual([
         1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000, 60000, 60000,
      ]);
      // Out of attempts: still unread, and no retry pending; polls rebind it.
      expect(m.binding.hasUnreadDatabaseTables()).toBe(true);
      expect(pending()).toBe(false);
   });

   it("reads a table whose read failed for a reason of its own once more, then gives up", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const { m, state, pending } = await facade();
         state.permanent = true;
         await m.bindCompiled({
            database: entries(),
            databaseAsGiven: true,
            observed: unread(),
         });
         await advance(10 * 60_000);
         expect(state.reads).toBe(1);
         expect(m.binding.hasUnreadDatabaseTables()).toBe(true);
         expect(pending()).toBe(false);
         expect(
            (warn.mock.calls as unknown as unknown[][]).filter(
               ([message]) =>
                  message ===
                  "Gave up reading bound tables again; they answer live until the next bind",
            ),
         ).toEqual([
            [
               "Gave up reading bound tables again; they answer live until the next bind",
               {
                  packageName: "pkg",
                  tier: "database",
                  attempts: 1,
                  tableCount: 1,
                  tables: [
                     {
                        sourceEntityId: ADDRESS,
                        detail: "the catalog read failed",
                     },
                  ],
               },
            ],
         ]);
      } finally {
         warn.mockRestore();
      }
   });

   it("counts a table's one more read from its first failure of its own, not from the bind", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const { m, state, pending } = await facade();
         await m.bindCompiled({
            database: entries(),
            databaseAsGiven: true,
            observed: new Map([
               [
                  ADDRESS,
                  { unread: "catalog_query_failed" as const, transient: true },
               ],
            ]),
         });
         // Three transient failures, read again each time.
         await advance(1_000);
         await advance(2_000);
         await advance(4_000);
         expect(state.reads).toBe(3);
         // The fourth fails for a reason of its own: it is read once more.
         state.permanent = true;
         await advance(8_000);
         expect(state.reads).toBe(4);
         expect(pending()).toBe(true);
         await advance(10 * 60_000);
         expect(state.reads).toBe(5);
         expect(pending()).toBe(false);
         expect(
            (warn.mock.calls as unknown as unknown[][])
               .filter(
                  ([message]) =>
                     message ===
                     "Gave up reading bound tables again; they answer live until the next bind",
               )
               .map(([, fields]) => (fields as { attempts: number }).attempts),
         ).toEqual([1]);
      } finally {
         warn.mockRestore();
      }
   });

   it("stops once the table reads", async () => {
      const { m, state, pending } = await facade();
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      await advance(1000);
      expect(state.reads).toBe(1);
      state.readable = true;
      await advance(2000);
      expect(state.reads).toBe(2);
      expect(m.binding.hasUnreadDatabaseTables()).toBe(false);
      expect(pending()).toBe(false);
      await advance(10 * 60_000);
      expect(state.reads).toBe(2);
   });

   it("counts each retry, what it read and its commit, and warns once it gives up", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const retries = (outcome: string) =>
            harness.collectCounter(
               "publisher_materialization_read_retry_total",
               { tier: "database", outcome },
            );
         const reads = (outcome: string) =>
            harness.collectCounter(
               "publisher_materialization_table_read_total",
               { trigger: "retry", tier: "database", outcome },
            );
         // One that recovers: its second retry reads the table.
         const recovering = await facade();
         await recovering.m.bindCompiled({
            database: entries(),
            databaseAsGiven: true,
            observed: unread(),
         });
         await advance(1000);
         recovering.state.readable = true;
         await advance(2000);
         expect(await retries("scheduled")).toBe(2);
         expect(await retries("recovered")).toBe(1);
         expect(await reads("unread")).toBe(1);
         expect(await reads("read")).toBe(1);
         expect(
            await harness.collectCounter(
               "publisher_materialization_rebind_total",
               { trigger: "retry", outcome: "success" },
            ),
         ).toBe(2);
         recovering.m.binding.dispose();

         // One that never reads: ten tries, then it gives up, once.
         const stuck = await facade();
         await stuck.m.bindCompiled({
            database: entries(),
            databaseAsGiven: true,
            observed: unread(),
         });
         await advance(10 * 60_000);
         expect(await retries("exhausted")).toBe(1);
         expect(
            (warn.mock.calls as unknown as unknown[][]).filter(
               ([message]) =>
                  message ===
                  "Gave up reading bound tables again; they answer live until the next bind",
            ),
         ).toEqual([
            [
               "Gave up reading bound tables again; they answer live until the next bind",
               {
                  packageName: "pkg",
                  tier: "database",
                  attempts: 10,
                  tableCount: 1,
                  // What the last read said, redacted, for the operator.
                  tables: [
                     {
                        sourceEntityId: ADDRESS,
                        detail: "Connection terminated unexpectedly",
                     },
                  ],
               },
            ],
         ]);
         stuck.m.binding.dispose();

         // One the session broker keeps turning away: never given up, read
         // again a minute apart past the ten tries, still kept on its
         // contract, and no second give-up.
         const busy = await facade();
         busy.state.busy = true;
         await busy.m.bindCompiled({
            database: entries(),
            databaseAsGiven: true,
            observed: new Map([
               [
                  ADDRESS,
                  {
                     unread: "catalog_query_failed" as const,
                     transient: true as const,
                     brokerRefused: true as const,
                  },
               ],
            ]),
         });
         await advance(10 * 60_000);
         const afterTen = busy.state.reads;
         await advance(5 * 60_000);
         expect(busy.state.reads - afterTen).toBeGreaterThanOrEqual(4);
         expect(await retries("exhausted")).toBe(1);
         busy.m.binding.dispose();
      } finally {
         warn.mockRestore();
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("schedules nothing for a bind that read every table, or that read none (a hand-made bind)", async () => {
      const { m, state } = await facade();
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: read(),
      });
      await m.bindCompiled({ database: entries(), databaseAsGiven: true });
      await advance(10 * 60_000);
      expect(state.reads).toBe(0);
   });

   it("cancels the pending retry when a bind replaces the entries", async () => {
      const { m, state } = await facade();
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: read(),
      });
      await advance(10 * 60_000);
      expect(state.reads).toBe(0);
      expect(m.binding.hasUnreadDatabaseTables()).toBe(false);
   });

   it("drops a read a bind overtook, and lets the new bind's retry start over", async () => {
      const { m, state } = await facade();
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      let release!: () => void;
      state.hold = new Promise((r) => (release = r));
      await advance(1000);
      expect(state.reads).toBe(1);
      // A new bind while that read waits on the warehouse.
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      state.readable = true;
      state.hold = undefined;
      release();
      await settle();
      // The overtaken read's answer is not applied...
      expect(m.binding.hasUnreadDatabaseTables()).toBe(true);
      // ...and the new bind's own retry runs on its first delay.
      await advance(1000);
      expect(state.reads).toBe(2);
      expect(m.binding.hasUnreadDatabaseTables()).toBe(false);
   });

   it("schedules nothing once the package is released, even with a read in flight", async () => {
      const { m, state, pending } = await facade();
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      m.binding.dispose();
      expect(pending()).toBe(false);
      await advance(10 * 60_000);
      expect(state.reads).toBe(0);

      const second = await facade();
      await second.m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      let release!: () => void;
      second.state.hold = new Promise((r) => (release = r));
      await advance(1000);
      expect(second.state.reads).toBe(1);
      second.m.binding.dispose();
      release();
      await advance(10 * 60_000);
      expect(second.state.reads).toBe(1);
   });

   it("retries only a table a source of this package reads", async () => {
      const { m, state } = await facade();
      const other = {
         "another-definition": { ...entries()[ADDRESS] },
      } as unknown as FreshnessManifest;
      await m.bindCompiled({
         database: other,
         databaseAsGiven: true,
         observed: new Map([
            ["another-definition", { unread: "timed_out" as const }],
         ]),
      });
      expect(m.binding.hasUnreadDatabaseTables()).toBe(false);
      await advance(10 * 60_000);
      expect(state.reads).toBe(0);
   });

   it("says a retry is pending only for a table a retry reads", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         // Two tables on two connections: `perm`'s read fails for a reason of
         // its own, `flaky`'s transiently.
         const failing = (message: string) => ({
            dialectName: "postgres",
            runSQL: async () => {
               throw new Error(message);
            },
         });
         const connections: Record<string, unknown> = {
            perm: failing("the catalog read failed"),
            flaky: failing("Connection terminated unexpectedly"),
         };
         const source = (name: string) => ({
            name,
            sourceID: `${name}@m.malloy`,
            connectionName: name,
            dialect: "postgres",
            sourceEntityId: `build-${name}`,
            sql: "SELECT 1",
            columns: [],
         });
         const m = new PackageMaterialization({
            packageName: () => "pkg",
            versionId: () => undefined,
            metadata: () => ({}) as never,
            models: () => new Map(),
            modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
            packagePath: () => "/pkg",
            malloyConfig: () => ({}) as never,
            connection: async (name: string) => connections[name] as never,
            buildPlanPackage: {} as never,
            publishedSurface: () => undefined,
         });
         await m.plan.load(
            okWorkerPlan(
               makePlanOutcome({
                  plan: makeBuildPlan({
                     graphs: ["perm", "flaky"].map((name) => ({
                        connectionName: name,
                        nodes: [
                           [{ sourceID: `${name}@m.malloy`, dependsOn: [] }],
                        ],
                     })),
                     sources: {
                        "perm@m.malloy": source("perm"),
                        "flaky@m.malloy": source("flaky"),
                     },
                  } as never),
               }),
            ),
         );
         const entry = (name: string) => ({
            ...entries()[ADDRESS],
            tableName: `public.${name}_t`,
            connectionName: name,
         });
         await m.bindCompiled({
            database: {
               "build-perm": entry("perm"),
               "build-flaky": entry("flaky"),
            } as unknown as FreshnessManifest,
            databaseAsGiven: true,
            observed: new Map([
               ["build-perm", { unread: "catalog_query_failed" as const }],
               [
                  "build-flaky",
                  { unread: "catalog_query_failed" as const, transient: true },
               ],
            ]),
         });
         // One retry read both; `perm` is then given up, `flaky` read again.
         await advance(1_000);
         const pendingFor = () =>
            Object.fromEntries(
               m.binding
                  .databaseTableUnreadWarnings()
                  .map((w) => [
                     w.sourceEntityId,
                     (w.message ?? "").includes("A retry is pending."),
                  ]),
            );
         expect(pendingFor()).toEqual({
            "build-perm": false,
            "build-flaky": true,
         });
         m.binding.dispose();
      } finally {
         warn.mockRestore();
      }
   });

   it("drops a read whose commit a bind queued ahead of it overtook", async () => {
      // A model whose served copy compiles only when `compiled` is released,
      // holding a commit open so a bind queues behind it.
      let compiled: Promise<void> | undefined;
      const model = new Proxy(
         {},
         {
            get: (_t, prop) =>
               prop === "prepareServedCopyOver"
                  ? () => compiled ?? Promise.resolve()
                  : prop === "servedCopyStale"
                    ? () => false
                    : prop === "then"
                      ? undefined
                      : () => undefined,
         },
      );
      const { m, state } = await facade(() => new Map([["m.malloy", model]]));
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      // The retry's read is in flight.
      let readDone!: () => void;
      state.hold = new Promise((r) => (readDone = r));
      await advance(1_000);
      expect(state.reads).toBe(1);
      // A commit holds the chain; a bind that reads the table queues behind it.
      let compileDone!: () => void;
      compiled = new Promise((r) => (compileDone = r));
      const holding = m.bindCompiled({ models: "installed" });
      await settle();
      const rebind = m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: read(),
      });
      await settle();
      // The retry's read fails, and its commit queues behind the bind.
      readDone();
      await settle();
      compiled = undefined;
      compileDone();
      await holding;
      await rebind;
      await settle();
      // The bind read the table: the retry's older failure is not kept.
      expect(m.binding.hasUnreadDatabaseTables()).toBe(false);
      m.binding.dispose();
   });

   it("drops a catalog rebind's read whose commit a bind queued ahead of it overtook", async () => {
      let compiled: Promise<void> | undefined;
      const model = new Proxy(
         {},
         {
            get: (_t, prop) =>
               prop === "prepareServedCopyOver"
                  ? () => compiled ?? Promise.resolve()
                  : prop === "servedCopyStale"
                    ? () => false
                    : prop === "then"
                      ? undefined
                      : () => undefined,
         },
      );
      const { m, state } = await facade(() => new Map([["m.malloy", model]]));
      state.readable = true;
      await m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: read(),
      });
      // A stored read failed: the rebind reads the table again, held.
      let readDone!: () => void;
      state.hold = new Promise((r) => (readDone = r));
      m.binding.reportIncompatible([ADDRESS]);
      await settle();
      // A commit holds the chain; a bind that leaves the table unread queues
      // behind it.
      let compileDone!: () => void;
      compiled = new Promise((r) => (compileDone = r));
      const holding = m.bindCompiled({ models: "installed" });
      await settle();
      const rebind = m.bindCompiled({
         database: entries(),
         databaseAsGiven: true,
         observed: unread(),
      });
      await settle();
      // The rebind's read completes (the table reads), and its commit
      // queues behind the bind. Any read after it waits.
      let laterDone!: () => void;
      const later = new Promise<void>((r) => (laterDone = r));
      readDone();
      await settle();
      state.hold = later;
      compiled = undefined;
      compileDone();
      await holding;
      await rebind;
      await settle();
      // The bind's observation stands: the rebind's older read is dropped.
      expect(m.binding.hasUnreadDatabaseTables()).toBe(true);
      m.binding.dispose();
      laterDone();
      await settle();
   });
});
