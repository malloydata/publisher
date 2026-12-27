// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The declaration alone decides a stored table's freshness: its window,
 * fallback and max. A manifest entry carries the table's `dataAsOf` and
 * nothing else about it, and a window, fallback or max a host still sends
 * on one is neither read nor refused. The bind stamps the declared facts on
 * every binding and entry the snapshot holds, so the pin, the stored-answer
 * retry guard and the covering-table refusal read them, and a run, a
 * host's included, commits its entries with `dataAsOf` alone.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { contractFor } from "../../test_helpers/contract_fixture";
import { SourceRefusedError } from "../../errors";
import type { Model } from "../package/model";
import { ModelServing, type ModelServingHost } from "../query/model_serving";
import { pin, refusingAt } from "./domain/binding";
import { freshnessOf } from "./domain/freshness";
import type {
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "./domain/types";
import type { Answer } from "./serve/leg";
import { PackageMaterialization } from "./package_materialization";
import { declaredFreshnessIndex, stampDataAsOf } from "./run/freshness_stamp";

const ADDRESS = "build-orders";
const SOURCE_ID = "orders@m.malloy";
const COLUMNS = [{ name: "id", type: "INTEGER" }];

/** A facade whose one planned table declares `fallback`. */
async function facade(fallback: "live" | "refuse") {
   const base = makeBuildPlan();
   const plan: BuildPlan = {
      ...base,
      sources: {
         [SOURCE_ID]: {
            ...base.sources[SOURCE_ID],
            freshness: { window: "1h", fallback },
         },
      },
   };
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => new Map<string, Model>(),
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () =>
         ({
            dialectName: "duckdb",
            runSQL: async () => {
               throw new Error("no reads");
            },
         }) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
   await m.plan.load(
      okWorkerPlan(
         makePlanOutcome({
            plan,
            materializePlans: {
               [SOURCE_ID]: {
                  sourceName: "orders",
                  sourceID: SOURCE_ID,
                  buildSourceName: "orders__build",
                  columns: [],
                  storedColumns: COLUMNS,
                  persist: {},
               } as never,
            },
            databaseSourceEligibility: {
               eligibleEntityIds: new Set([ADDRESS]),
               refused: {},
            },
         }),
      ),
   );
   return m;
}

/**
 * The table, bound by a host's manifest that says `hostFallback`, with the
 * window and max fields a host sent before 0.25.0 (`overrides`).
 */
const hosted = (
   hostFallback: "live" | "refuse",
   ageSeconds: number,
   overrides: Record<string, unknown> = { freshnessWindowSeconds: 3600 },
): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName: "orders_t",
         connectionName: "duckdb",
         contract: contractFor(),
         schema: COLUMNS,
         dataAsOf: new Date(Date.now() - ageSeconds * 1000).toISOString(),
         freshnessFallback: hostFallback,
         ...overrides,
      },
   }) as unknown as FreshnessManifest;

const observed = (): ReadonlyMap<string, ObservedColumns> =>
   new Map([[ADDRESS, { columns: COLUMNS }]]);

async function boundSnapshot(
   declared: "live" | "refuse",
   host: "live" | "refuse",
   ageSeconds = 60,
) {
   const m = await facade(declared);
   await m.bindCompiled({
      database: hosted(host, ageSeconds),
      databaseAsGiven: true,
      observed: observed(),
   });
   return m.binding.snapshot();
}

interface Stage {
   answerRefusesLive(answer: Answer, pinned: unknown): boolean;
   assertNotRefused(
      ctx: unknown,
      prepared: unknown,
      answer: Answer,
      pinned: unknown,
   ): Promise<void>;
}

const stage = () =>
   new ModelServing({
      packageName: "p",
      modelPath: "m.malloy",
      servedCopy: () => ({}),
      servingHost: () => ({
         materializedTables: () => ({
            planned: new Map([[SOURCE_ID, { sourceEntityId: ADDRESS }]]),
         }),
      }),
   } as unknown as ModelServingHost) as unknown as Stage;

const ADHOC = { kind: "adhoc", query: "run: orders" } as const;

describe("a declared refuse table whose host manifest says live", () => {
   it("is bound as refuse, on its entry and its binding", async () => {
      const snapshot = await boundSnapshot("refuse", "live");
      expect(snapshot.entries[ADDRESS]?.freshnessFallback).toBe("refuse");
      for (const b of snapshot.bindings) {
         expect(b.freshnessFallback).toBe("refuse");
      }
   });

   it("never retries live on a failed stored answer (a rollup over it included)", async () => {
      const snapshot = await boundSnapshot("refuse", "live");
      const pinned = pin(snapshot, new Date());
      const answer = {
         leg: "rollup",
         considered: [],
         answer: {
            runnable: {},
            tablesRead: undefined,
            shapeBindings: [],
            virtualMap: undefined,
            graftScope: undefined,
            rollupBaseSourceID: SOURCE_ID,
            storeFailureFallback: "base",
         },
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set([ADDRESS]),
      } as unknown as Answer;
      expect(stage().answerRefusesLive(answer, pinned)).toBe(true);
   });

   for (const [kind, code] of [
      ["rollup", "rollup_stale"],
      ["view", "view_stale"],
      ["query", "query_stale"],
   ] as const) {
      it(`refuses the ${kind} it would have answered, past its bound`, async () => {
         // Three hours old: past its 1h window's 2h default bound.
         const snapshot = await boundSnapshot("refuse", "live", 3 * 3600);
         const live = {
            leg: "live",
            considered: [
               { kind, outcome: "skipped", code, tableIds: [ADDRESS] },
            ],
            databaseRead: new Set(),
         } as unknown as Answer;
         const runnable = {
            getPreparedQuery: async () => ({
               _query: { structRef: { sourceID: "other@m" }, pipeline: [] },
               _modelDef: { name: "m", exports: [], contents: {} },
            }),
         };
         await expect(
            stage().assertNotRefused(
               { request: {}, target: ADHOC },
               { liveRunnable: runnable },
               live,
               pin(snapshot, new Date()),
            ),
         ).rejects.toBeInstanceOf(SourceRefusedError);
      });
   }
});

describe("a declared live table whose host manifest says refuse", () => {
   it("is bound as live: a host's fallback is not read", async () => {
      const snapshot = await boundSnapshot("live", "refuse");
      expect(snapshot.entries[ADDRESS]?.freshnessFallback).toBe("live");
      for (const b of snapshot.bindings) {
         expect(b.freshnessFallback).toBe("live");
      }
   });
});

describe("a host-orchestrated run's committed entries", () => {
   it("carry its dataAsOf and none of the host's freshness fields", () => {
      const plan = makeBuildPlan();
      const index = declaredFreshnessIndex({
         ...plan,
         sources: {
            [SOURCE_ID]: {
               ...plan.sources[SOURCE_ID],
               freshness: { window: "1h", fallback: "refuse" },
            },
         },
      });
      const stamped = stampDataAsOf(
         {
            [ADDRESS]: {
               sourceEntityId: ADDRESS,
               physicalTableName: "orders_t",
               freshnessWindowSeconds: 86_400,
               freshnessFallback: "live",
               freshnessMaxSeconds: 999_999,
            } as ManifestEntry,
         },
         index,
         new Set(),
         new Date("2026-12-13T00:00:00.000Z"),
      );
      expect(stamped[ADDRESS]).toEqual({
         sourceEntityId: ADDRESS,
         physicalTableName: "orders_t",
         dataAsOf: "2026-12-13T00:00:00.000Z",
      });
   });
});

describe("a refuse table whose age cannot be read", () => {
   it("reads as expired, never fresh; so does a live one with no anchor", () => {
      const at = new Date();
      expect(
         freshnessOf(
            { freshnessWindowSeconds: 3600, freshnessFallback: "refuse" },
            at,
         ),
      ).toBe("expired");
      expect(
         freshnessOf(
            {
               dataAsOf: "not a date",
               freshnessWindowSeconds: 3600,
               freshnessFallback: "refuse",
            },
            at,
         ),
      ).toBe("expired");
      expect(
         freshnessOf(
            { freshnessWindowSeconds: 3600, freshnessFallback: "live" },
            at,
         ),
      ).toBe("expired");
   });
});

describe("a host-bound table with a window and no dataAsOf", () => {
   // A missing or unparseable anchor is the epoch: the table is past its
   // bound at bind, never fresh, and its source answers per its fallback.
   const unanchored = async (
      declared: "live" | "refuse",
      dataAsOf: string | undefined,
   ) => {
      const m = await facade(declared);
      const manifest = hosted(declared, 0);
      const entry = manifest[ADDRESS] as unknown as Record<string, unknown>;
      if (dataAsOf === undefined) delete entry.dataAsOf;
      else entry.dataAsOf = dataAsOf;
      await m.bindCompiled({
         database: manifest,
         databaseAsGiven: true,
         observed: observed(),
      });
      return m.binding.snapshot();
   };

   for (const dataAsOf of [undefined, "not a date"]) {
      const label = dataAsOf === undefined ? "missing" : "unparseable";

      it(`answers a live declaration live (${label} dataAsOf)`, async () => {
         const snapshot = await unanchored("live", dataAsOf);
         const at = new Date();
         expect(freshnessOf(snapshot.entries[ADDRESS]!, at)).toBe("expired");
         const pinned = pin(snapshot, at);
         for (const b of snapshot.bindings.filter(
            (b) => b.virtualHandle === ADDRESS,
         )) {
            expect(pinned.serves(b)).toBe(false);
         }
      });

      it(`refuses a refuse declaration with load-table-expired (${label} dataAsOf)`, async () => {
         const snapshot = await unanchored("refuse", dataAsOf);
         const runnable = {
            getPreparedQuery: async () => ({
               _query: { structRef: { sourceID: SOURCE_ID }, pipeline: [] },
               _modelDef: { name: "m", exports: [], contents: {} },
            }),
         };
         const refused = await stage()
            .assertNotRefused(
               { request: {}, target: ADHOC },
               { liveRunnable: runnable },
               {
                  leg: "live",
                  considered: [],
                  databaseRead: new Set(),
               } as never,
               pin(snapshot, new Date()),
            )
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expect(refused).toBeInstanceOf(SourceRefusedError);
         expect((refused as SourceRefusedError).finding.code).toBe(
            "load-table-expired",
         );
      });
   }
});

describe("a refuse table the bind takes out of serving", () => {
   it("is carried as withdrawn, not unbuilt, and refuses with load-table-withdrawn", async () => {
      const m = await facade("refuse");
      await m.bindCompiled({
         database: hosted("refuse", 60),
         databaseAsGiven: true,
         // Its column is retyped since its build: it no longer holds what
         // its contract records, so the bind leaves it out.
         observed: new Map([
            [ADDRESS, { columns: [{ name: "id", type: "VARCHAR" }] }],
         ]),
      });
      const snapshot = m.binding.snapshot();
      expect(snapshot.entries[ADDRESS]).toBeUndefined();
      expect(refusingAt(snapshot, ADDRESS)).toMatchObject({
         built: true,
         withdrawn: true,
      });
      const runnable = {
         getPreparedQuery: async () => ({
            _query: { structRef: { sourceID: SOURCE_ID }, pipeline: [] },
            _modelDef: { name: "m", exports: [], contents: {} },
         }),
      };
      const refused = await stage()
         .assertNotRefused(
            { request: {}, target: ADHOC },
            { liveRunnable: runnable },
            { leg: "live", considered: [], databaseRead: new Set() } as never,
            pin(snapshot, new Date()),
         )
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect((refused as SourceRefusedError).finding.code).toBe(
         "load-table-withdrawn",
      );
   });

   it("answers a live declaration live while the table is withdrawn, whatever the host's fallback", async () => {
      const m = await facade("live");
      await m.bindCompiled({
         database: hosted("refuse", 60),
         databaseAsGiven: true,
         observed: new Map([
            [ADDRESS, { columns: [{ name: "id", type: "VARCHAR" }] }],
         ]),
      });
      const snapshot = m.binding.snapshot();
      expect(snapshot.entries[ADDRESS]).toBeUndefined();
      expect(refusingAt(snapshot, ADDRESS) !== undefined).toBe(false);
      // The same with a host's live: the declaration alone decides.
      const live = await facade("live");
      await live.bindCompiled({
         database: hosted("live", 60),
         databaseAsGiven: true,
         observed: new Map([
            [ADDRESS, { columns: [{ name: "id", type: "VARCHAR" }] }],
         ]),
      });
      expect(refusingAt(live.binding.snapshot(), ADDRESS) !== undefined).toBe(
         false,
      );
   });
});

describe("a declared window's bound under a host's overrides", () => {
   // The declaration: window=1h, refuse, no max, so its bound is 2h. Each
   // case is a field a host sent before 0.25.0; none moves the bound.
   const cases = [
      ["no host field", {}],
      ["a wider host window (24h)", { freshnessWindowSeconds: 86_400 }],
      ["a narrower host window (10m)", { freshnessWindowSeconds: 600 }],
      ["a looser host max (10h+)", { freshnessMaxSeconds: 40_000 }],
      ["a tighter host max (1m)", { freshnessMaxSeconds: 60 }],
   ] as const;

   const bound = async (
      overrides: Record<string, unknown>,
      ageSeconds: number,
   ) => {
      const m = await facade("refuse");
      await m.bindCompiled({
         database: hosted("live", ageSeconds, overrides),
         databaseAsGiven: true,
         observed: observed(),
      });
      return m.binding.snapshot();
   };

   for (const [label, overrides] of cases) {
      it(`expires the table at 10h old, under ${label}`, async () => {
         const snapshot = await bound(overrides, 10 * 3600);
         const entry = snapshot.entries[ADDRESS];
         expect(entry).toBeDefined();
         expect(entry!.freshnessWindowSeconds).toBe(3600);
         expect(entry!.freshnessMaxSeconds).toBeUndefined();
         expect(entry!.freshnessFallback).toBe("refuse");
         expect(freshnessOf(entry!, new Date())).toBe("expired");
      });

      it(`serves the table stale at 90m old, under ${label}`, async () => {
         const snapshot = await bound(overrides, 90 * 60);
         const at = new Date();
         expect(freshnessOf(snapshot.entries[ADDRESS]!, at)).toBe("stale");
         const binding = snapshot.bindings.find(
            (b) => b.virtualHandle === ADDRESS,
         );
         expect(binding).toBeDefined();
         expect(binding!.freshnessWindowSeconds).toBe(3600);
         expect(binding!.freshnessMaxSeconds).toBeUndefined();
         expect(pin(snapshot, at).serves(binding!)).toBe(true);
      });
   }
});
