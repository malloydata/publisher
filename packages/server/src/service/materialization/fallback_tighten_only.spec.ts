// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A declared `freshness.fallback="refuse"` is tighten-only (Kyle's ruling,
 * with `freshness.max`): a host's manifest entry can never loosen it to
 * `live`, and may tighten a declared `live` to `refuse`. The bind stamps
 * the resolved fallback on every binding and entry the snapshot holds, so
 * the stored-answer retry guard and the covering-table refusal read it, and
 * a host-orchestrated run stamps its committed entries by the same rule.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { contractFor } from "../../test_helpers/contract_fixture";
import { SourceRefusedError } from "../../errors";
import type { Model } from "../model";
import { ModelServing, type ModelServingHost } from "../model_serving";
import { pin, refusingAt } from "./domain/binding";
import { effectiveFreshnessFallback, freshnessOf } from "./domain/freshness";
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
   await m.applyLoadBuildPlan(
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

/** The table, bound by a host's manifest that says `hostFallback`. */
const hosted = (
   hostFallback: "live" | "refuse",
   ageSeconds: number,
): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName: "orders_t",
         connectionName: "duckdb",
         contract: contractFor(),
         schema: COLUMNS,
         dataAsOf: new Date(Date.now() - ageSeconds * 1000).toISOString(),
         freshnessWindowSeconds: 3600,
         freshnessFallback: hostFallback,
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
   return m.snapshot();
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

describe("effectiveFreshnessFallback", () => {
   it("never loosens a declared refuse, and lets a host tighten a declared live", () => {
      expect(effectiveFreshnessFallback("refuse", "live")).toBe("refuse");
      expect(effectiveFreshnessFallback("stale_ok", "live")).toBe("refuse");
      expect(effectiveFreshnessFallback("live", "refuse")).toBe("refuse");
      expect(effectiveFreshnessFallback(undefined, "refuse")).toBe("refuse");
      // Otherwise the entry's own value stands.
      expect(effectiveFreshnessFallback("live", undefined)).toBeUndefined();
      expect(effectiveFreshnessFallback(undefined, undefined)).toBeUndefined();
   });
});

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
               { request: {} },
               { liveRunnable: runnable },
               live,
               pin(snapshot, new Date()),
            ),
         ).rejects.toBeInstanceOf(SourceRefusedError);
      });
   }
});

describe("a declared live table whose host manifest says refuse", () => {
   it("is bound as refuse: a host may tighten it", async () => {
      const snapshot = await boundSnapshot("live", "refuse");
      expect(snapshot.entries[ADDRESS]?.freshnessFallback).toBe("refuse");
   });
});

describe("a host-orchestrated run's committed entries", () => {
   it("keep a declared refuse though the host's entry says live", () => {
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
               freshnessFallback: "live",
            } as ManifestEntry,
         },
         index,
         new Set(),
         new Date(),
      );
      expect(stamped[ADDRESS].freshnessFallback).toBe("refuse");
   });
});

describe("a refuse table whose age cannot be read", () => {
   it("reads as expired, never fresh; a live one with no anchor stays fresh", () => {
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
      ).toBe("fresh");
   });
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
      const snapshot = m.snapshot();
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
            { request: {} },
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

   it("keeps a host's refuse over a live declaration while the table is withdrawn", async () => {
      const m = await facade("live");
      await m.bindCompiled({
         database: hosted("refuse", 60),
         databaseAsGiven: true,
         observed: new Map([
            [ADDRESS, { columns: [{ name: "id", type: "VARCHAR" }] }],
         ]),
      });
      const snapshot = m.snapshot();
      expect(snapshot.entries[ADDRESS]).toBeUndefined();
      expect(refusingAt(snapshot, ADDRESS)).toMatchObject({
         withdrawn: true,
      });
      // The declaration alone, with no host refuse: answered live.
      const live = await facade("live");
      await live.bindCompiled({
         database: hosted("live", 60),
         databaseAsGiven: true,
         observed: new Map([
            [ADDRESS, { columns: [{ name: "id", type: "VARCHAR" }] }],
         ]),
      });
      expect(refusingAt(live.snapshot(), ADDRESS) !== undefined).toBe(false);
   });
});

describe("a declared window's bound under a host's window", () => {
   for (const [label, hostWindow] of [
      ["a wider host window (24h)", 86_400],
      ["no host window", undefined],
   ] as const) {
      it(`expires a table declared window=1h with refuse at 10h old, under ${label}`, async () => {
         const m = await facade("refuse");
         const given = (
            hosted("refuse", 10 * 3600) as unknown as Record<
               string,
               Record<string, unknown>
            >
         )[ADDRESS];
         const { freshnessWindowSeconds: _declared, ...rest } = given;
         await m.bindCompiled({
            database: {
               [ADDRESS]: {
                  ...rest,
                  ...(hostWindow !== undefined
                     ? { freshnessWindowSeconds: hostWindow }
                     : {}),
               },
            } as never,
            databaseAsGiven: true,
            observed: observed(),
         });
         const snapshot = m.snapshot();
         const at = new Date();
         const entry = snapshot.entries[ADDRESS];
         expect(entry).toBeDefined();
         // Twice the declared 1h window, whatever the host's says.
         expect(freshnessOf(entry!, at)).toBe("expired");
         const binding = snapshot.bindings.find(
            (b) => b.virtualHandle === ADDRESS,
         );
         if (binding) expect(binding.freshnessMaxSeconds).toBe(7200);
      });
   }
});
