// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query pipeline over a fake leg list, one test per stage: each stage is
 * driven with fake legs, a fake governor and fake runnables, so what is
 * pinned in is what flows out of the stage and nothing reads a warehouse.
 */

import type { QueryMaterializer, VirtualMap } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   type Binding,
   makeSnapshot,
   type Pinned,
} from "./materialization/domain/binding";
import { LegDecline } from "./materialization/domain/leg_decline";
import type { BuildManifest } from "./materialization/domain/types";
import type { GraftScope } from "./gate_classification";
import {
   type Answer,
   type Leg,
   type LegAnswer,
   LIVE_ANSWER,
   runManifestOf,
   servedFromOf,
} from "./materialization/serve/leg";
import { AccessDeniedError, InvalidQueryRequestError } from "../errors";
import { resetMaterializationTelemetryForTesting } from "../materialization_metrics";
import { startMetricsHarness } from "../test_helpers/metrics_harness";
import { DuckLakeCatalogUnavailableError } from "./ducklake_catalog_unavailable";
import {
   ModelServing,
   type ModelServingHost,
   querySpanAttributes,
   servedByExtracts,
} from "./model_serving";
import type { QueryPrivileges } from "./model_query_request";
import { queryTargetOf } from "./query_target";

const runnable = (tag: string) => ({ tag }) as unknown as QueryMaterializer;
const virtualMap = new Map() as unknown as VirtualMap;

const binding = (sourceName: string, extra: Partial<Binding> = {}): Binding =>
   ({
      kind: "persist",
      tier: "database",
      sourceName,
      connectionName: "pg",
      virtualHandle: `eid-${sourceName}`,
      tablePath: `pg.t_${sourceName}`,
      schema: [],
      ...extra,
   }) as unknown as Binding;

const answer = (extra: Partial<LegAnswer> = {}): LegAnswer => ({
   runnable: runnable("routed"),
   tablesRead: undefined,
   shapeBindings: [],
   virtualMap: undefined,
   graftScope: undefined,
   ...extra,
});

/** A leg that records the pin each call saw, and answers or declines. */
function fakeLeg(
   kind: Leg["kind"],
   behaviour: { applies?: boolean; answers?: LegAnswer; throws?: unknown },
   seen: Pinned[],
): Leg {
   return {
      kind,
      applies: (_q, p) => {
         seen.push(p);
         return behaviour.applies ?? true;
      },
      attempt: async (_q, p) => {
         seen.push(p);
         if (behaviour.answers) return behaviour.answers;
         throw behaviour.throws ?? new Error(`${kind} does not answer`);
      },
   };
}

const NO_PRIVILEGES = {
   bypassFilters: false,
   bypassAuthorize: false,
   includeHiddenFilesAndSources: false,
} as unknown as QueryPrivileges;

/** A host serving `legs`, with a governor that records each request. */
function host(
   legs: readonly Leg[],
   overrides: Partial<ModelServingHost> = {},
): { host: ModelServingHost; governed: unknown[]; snapshots: number } {
   const governed: unknown[] = [];
   const counts = { snapshots: 0 };
   const governor = {
      hasAnyAuthorizeNote: () => false,
      resolveAuthorizeSourceFromRunnable: async () => "orders",
      govern: async (request: unknown, target: { runnable: unknown }) => {
         governed.push(request);
         return {
            runnable: target.runnable,
            decision: { grafts: [], enforced: [] },
         };
      },
      unboundGateDenial: () => undefined,
      authorizeReferencedGivenNames: new Set<string>(),
   };
   const h = {
      packageName: "p",
      modelPath: "m.malloy",
      governor,
      snapshot: () => {
         counts.snapshots++;
         return makeSnapshot([], {});
      },
      legs: () => legs,
      withoutPreaggregateEntries: (m: BuildManifest | undefined) => m,
      assertFilterGivens: () => {},
      resolveQueryMetadata: () => undefined,
      ...overrides,
   } as unknown as ModelServingHost;
   return {
      host: h,
      governed,
      get snapshots() {
         return counts.snapshots;
      },
   };
}

/** The pipeline's private stages, driven one at a time. */
interface Stages {
   pin(): Pinned;
   queryStringOf(ctx: unknown): string;
   route(
      ctx: unknown,
      prepared: unknown,
      pinned: Pinned,
      admitted: unknown,
      servedCopy: unknown,
   ): Promise<Answer>;
   govern(
      ctx: unknown,
      admitted: unknown,
      prepared: unknown,
      answer: Answer,
   ): Promise<{ runnable: unknown; compiledSource: string | undefined }>;
   execute(
      ctx: unknown,
      args: unknown,
   ): Promise<{ answer: Answer; run: { result: unknown } }>;
}
const stages = (h: ModelServingHost) =>
   new ModelServing(h) as unknown as Stages;

const ctxOf = (request: Record<string, unknown> = {}) => {
   const full = { query: "run: orders -> by_day", ...request };
   return {
      audit: {},
      request: full,
      target: queryTargetOf(full),
      privileges: NO_PRIVILEGES,
      startTime: 0,
   };
};
const prepared = {
   queryString: "\nrun: orders -> by_day",
   liveRunnable: {
      ...runnable("live"),
      // The author's compile the router reads a source's gates and row
      // scope from: an ungated source with no `where:`, so a leg reading a
      // stored table is judged on nothing it scopes.
      getPreparedQuery: async () => ({
         _query: { structRef: "orders", pipeline: [] },
         _modelDef: {
            name: "m",
            exports: [],
            contents: {
               orders: {
                  type: "table",
                  name: "orders",
                  tablePath: "orders",
                  connection: "duckdb",
                  dialect: "duckdb",
                  fields: [{ name: "id", type: "number" }],
               },
            },
         },
      }),
   } as unknown as QueryMaterializer,
   surfaceGivens: undefined,
};
const admitted = {
   boundary: "cleared",
   callerRegion: undefined,
   earlySource: "orders",
};

describe("the query pipeline over a fake leg list", () => {
   it("pin: one snapshot read, and every leg reads that one pin", async () => {
      const seen: Pinned[] = [];
      const legs = [
         fakeLeg("view", { applies: false }, seen),
         fakeLeg(
            "rollup",
            { throws: new LegDecline("rollup_not_built") },
            seen,
         ),
         fakeLeg("served", { answers: answer() }, seen),
      ];
      const fake = host(legs);
      const s = stages(fake.host);
      const pinned = s.pin();
      await s.route(ctxOf(), prepared, pinned, admitted, {});
      expect(fake.snapshots).toBe(1);
      expect(seen.length).toBeGreaterThan(0);
      for (const p of seen) expect(p).toBe(pinned);
   });

   it("prepare: a named view is quoted, and a malformed request is refused", () => {
      const s = stages(host([]).host);
      expect(
         s.queryStringOf(
            ctxOf({ query: undefined, sourceName: "or ders", queryName: "v" }),
         ),
      ).toBe("\nrun: `or ders` -> `v`");
      expect(s.queryStringOf(ctxOf())).toBe("\nrun: orders -> by_day");
      expect(() => ctxOf({ query: undefined, sourceName: "orders" })).toThrow(
         InvalidQueryRequestError,
      );
   });

   it("route: legs in order, the first that answers wins, each skip recorded with its decline", async () => {
      const seen: Pinned[] = [];
      const served = answer({ tablesRead: [binding("orders")], virtualMap });
      const s = stages(
         host([
            fakeLeg("view", { applies: false }, seen),
            fakeLeg(
               "rollup",
               {
                  throws: new LegDecline(
                     "rollup_grain_too_coarse",
                     "the rollup is by month",
                  ),
               },
               seen,
            ),
            fakeLeg("served", { answers: served }, seen),
         ]).host,
      );
      const a = await s.route(ctxOf(), prepared, s.pin(), admitted, {});
      expect(a.leg).toBe("served");
      expect(a.leg !== "live" && a.answer).toBe(served);
      expect(a.considered).toEqual([
         { kind: "view", outcome: "skipped", reason: "not_applicable" },
         {
            kind: "rollup",
            outcome: "skipped",
            reason: "does_not_answer",
            detail: "the rollup is by month",
            code: "rollup_grain_too_coarse",
            callerDetail: "the rollup is by month",
         },
         { kind: "served", outcome: "used" },
      ]);
   });

   it("route: a leg's own error is a skip with no code, and no answer is live", async () => {
      const s = stages(
         host([fakeLeg("served", { throws: new Error("boom") }, [])]).host,
      );
      const a = await s.route(ctxOf(), prepared, s.pin(), admitted, {});
      expect(a.leg).toBe("live");
      expect(a.considered).toEqual([
         {
            kind: "served",
            outcome: "skipped",
            reason: "does_not_answer",
            detail: "boom",
         },
      ]);
   });

   it("govern: the answer's graft scope, past-gate flag and served-copy ceiling reach govern(), on the routed runnable", async () => {
      const graftScope = { cacheScope: "served" } as unknown as GraftScope;
      const routed = answer({ graftScope });
      const fake = host([]);
      const s = stages(fake.host);
      const routedAnswer: Answer = {
         leg: "served",
         considered: [],
         answer: routed,
         pastEntryPointGate: true,
         runFailed: false,
         databaseRead: new Set(),
      };
      const governed = await s.govern(
         ctxOf({ query: undefined, sourceName: "orders", queryName: "v" }),
         admitted,
         prepared,
         routedAnswer,
      );
      expect(governed.runnable).toBe(routed.runnable);
      expect(fake.governed[0]).toMatchObject({
         graftScope,
         routedPastEntryPointGate: true,
         ceiling: { answeredBy: "served_copy" },
      });
      const live = await s.govern(
         ctxOf({ query: undefined, sourceName: "orders", queryName: "v" }),
         admitted,
         prepared,
         LIVE_ANSWER,
      );
      expect(live.runnable).toBe(prepared.liveRunnable);
      expect(fake.governed[1]).toMatchObject({
         graftScope: undefined,
         routedPastEntryPointGate: false,
      });
   });

   it("govern: a routed answer governance refuses counts its leg denied, and a live one counts nothing", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const fake = host([]);
         const denying = {
            ...(fake.host.governor as object),
            govern: async () => {
               throw AccessDeniedError.forSource("orders");
            },
         };
         const s = stages({
            ...fake.host,
            governor: denying,
         } as unknown as ModelServingHost);
         const ctx = ctxOf({
            query: undefined,
            sourceName: "orders",
            queryName: "v",
         });
         const routedAnswer: Answer = {
            leg: "rollup",
            considered: [],
            answer: answer(),
            pastEntryPointGate: false,
            runFailed: false,
            databaseRead: new Set(),
         };
         await expect(
            s.govern(ctx, admitted, prepared, routedAnswer),
         ).rejects.toBeInstanceOf(AccessDeniedError);
         await expect(
            s.govern(ctx, admitted, prepared, LIVE_ANSWER),
         ).rejects.toBeInstanceOf(AccessDeniedError);
         expect(
            await harness.collectAttributes("publisher_query_route_total"),
         ).toEqual([{ leg: "rollup", outcome: "denied", reason: "NONE" }]);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("govern: a routed answer governance refuses while live is allowed is answered live, with the skip recorded, counted and reported", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const fake = host([]);
         const reports: unknown[] = [];
         const routedOnly = {
            ...(fake.host.governor as object),
            govern: async (_r: unknown, target: { runnable: unknown }) => {
               if (target.runnable !== prepared.liveRunnable) {
                  throw AccessDeniedError.forSource("orders");
               }
               return {
                  runnable: target.runnable,
                  decision: { grafts: [], enforced: [] },
               };
            },
         };
         const s = stages({
            ...fake.host,
            governor: routedOnly,
            reportUnprovenAnswer: (r: unknown) => reports.push(r),
         } as unknown as ModelServingHost);
         const routedAnswer: Answer = {
            leg: "rollup",
            considered: [
               { kind: "view", outcome: "skipped", reason: "not_applicable" },
               { kind: "rollup", outcome: "used" },
            ],
            answer: answer({ rollupMember: "orders__rollup_0" }),
            pastEntryPointGate: true,
            runFailed: false,
            databaseRead: new Set(),
         };
         const governed = (await s.govern(
            ctxOf({ query: undefined, sourceName: "orders", queryName: "v" }),
            admitted,
            prepared,
            routedAnswer,
         )) as unknown as { runnable: unknown; answer: Answer };
         expect(governed.runnable).toBe(prepared.liveRunnable);
         expect(governed.answer.leg).toBe("live");
         expect(governed.answer.considered).toEqual([
            { kind: "view", outcome: "skipped", reason: "not_applicable" },
            {
               kind: "rollup",
               outcome: "skipped",
               reason: "does_not_answer",
               code: "rollup_access_unproven",
               members: {
                  orders__rollup_0: { code: "rollup_access_unproven" },
               },
            },
         ]);
         expect(reports).toEqual([{ leg: "rollup", sourceName: "orders" }]);
         expect(
            await harness.collectAttributes(
               "publisher_query_answer_unproven_total",
            ),
         ).toEqual([{ leg: "rollup" }]);
         // Not a denial: the query was answered.
         expect(
            await harness.collectAttributes("publisher_query_route_total"),
         ).toEqual([]);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("govern: the unproven-answer report names the source as the caller queried it, never the compiled name", async () => {
      const fake = host([]);
      const reports: unknown[] = [];
      // Under a renamed export (`import { orders is internal_orders }`) the
      // compiled run target can carry the declared name the package does
      // not publish.
      const s = stages({
         ...fake.host,
         governor: {
            ...(fake.host.governor as object),
            resolveAuthorizeSourceFromRunnable: async () => "internal_orders",
            govern: async (_r: unknown, target: { runnable: unknown }) => {
               if (target.runnable !== prepared.liveRunnable) {
                  throw AccessDeniedError.forSource("orders");
               }
               return {
                  runnable: target.runnable,
                  decision: { grafts: [], enforced: [] },
               };
            },
         },
         reportUnprovenAnswer: (r: unknown) => reports.push(r),
      } as unknown as ModelServingHost);
      const routedAnswer = (): Answer => ({
         leg: "rollup",
         considered: [{ kind: "rollup", outcome: "used" }],
         answer: answer({ rollupMember: "orders__rollup_0" }),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      });
      for (const request of [
         { query: "run: orders -> { aggregate: n }" },
         { query: undefined, sourceName: "orders", queryName: "by_day" },
      ]) {
         await s.govern(ctxOf(request), admitted, prepared, routedAnswer());
      }
      expect(reports).toEqual([
         { leg: "rollup", sourceName: "orders" },
         { leg: "rollup", sourceName: "orders" },
      ]);
   });

   it("govern: a bypass request whose routed answer is unproven, answered live, writes one bypass audit line", async () => {
      const fake = host([]);
      const auditLines: unknown[] = [];
      // As the real governor does: the bind writes the bypass audit line
      // first, unless the request says it was written, then proves the
      // inherited filters, which refuses the routed compile here.
      const s = stages({
         ...fake.host,
         governor: {
            ...(fake.host.governor as object),
            govern: async (
               r: { bypassAuthorize?: boolean; bypassAlreadyNoted?: boolean },
               target: { runnable: unknown },
            ) => {
               if (r.bypassAuthorize && !r.bypassAlreadyNoted) {
                  auditLines.push(target.runnable);
               }
               if (target.runnable !== prepared.liveRunnable) {
                  throw AccessDeniedError.forSource("orders");
               }
               return {
                  runnable: target.runnable,
                  decision: { grafts: [], enforced: [] },
               };
            },
         },
      } as unknown as ModelServingHost);
      const routedAnswer: Answer = {
         leg: "rollup",
         considered: [{ kind: "rollup", outcome: "used" }],
         answer: answer({ rollupMember: "orders__rollup_0" }),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      };
      const governed = (await s.govern(
         {
            ...ctxOf({
               query: undefined,
               sourceName: "orders",
               queryName: "v",
            }),
            privileges: { ...NO_PRIVILEGES, bypassAuthorize: true },
         },
         admitted,
         prepared,
         routedAnswer,
      )) as unknown as { answer: Answer };
      expect(governed.answer.leg).toBe("live");
      expect(auditLines).toHaveLength(1);
   });

   it("govern: a routed answer live refuses too is refused with live's own refusal", async () => {
      const fake = host([]);
      const liveDenial = AccessDeniedError.forSource("orders");
      const s = stages({
         ...fake.host,
         governor: {
            ...(fake.host.governor as object),
            govern: async (_r: unknown, target: { runnable: unknown }) => {
               throw target.runnable === prepared.liveRunnable
                  ? liveDenial
                  : new AccessDeniedError("the routed compile's own words");
            },
         },
      } as unknown as ModelServingHost);
      const routedAnswer: Answer = {
         leg: "served",
         considered: [{ kind: "served", outcome: "used" }],
         answer: answer(),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      };
      await expect(
         s.govern(
            ctxOf({ query: undefined, sourceName: "orders", queryName: "v" }),
            admitted,
            prepared,
            routedAnswer,
         ),
      ).rejects.toBe(liveDenial);
   });

   it("span: names how a query was served as the metrics do, with what it was measured on", () => {
      expect(
         querySpanAttributes({
            servedFrom: "database",
            mode: "local",
            measuredOn: "table",
         }),
      ).toEqual({
         "malloy.model.query.served_from": "database",
         "malloy.materialization.mode": "local",
         "malloy.model.query.measured_on": "table",
      });
      // A simulated answer is never a stored hit: no served_from.
      expect(
         querySpanAttributes({
            servedFrom: "database",
            mode: "simulated",
            measuredOn: "live",
         }),
      ).toEqual({
         "malloy.materialization.mode": "simulated",
         "malloy.model.query.measured_on": "live",
      });
      expect(querySpanAttributes({ measuredOn: "live" })).toEqual({});
   });

   it("run: a stored run that fails is retried live when every binding it read allows it", async () => {
      const result = { data: { rowCount: 1 } };
      const failing = {
         getPreparedResult: async () => {
            throw new Error("store down");
         },
      } as unknown as QueryMaterializer;
      const live = {
         getPreparedResult: async () => ({
            resultExplore: { limit: undefined },
            connectionName: "duckdb",
         }),
         run: async () => result,
      } as unknown as QueryMaterializer;
      const fake = host([]);
      const s = stages(fake.host);
      const routedAnswer: Answer = {
         leg: "served",
         considered: [{ kind: "served", outcome: "used" }],
         answer: answer({
            runnable: failing,
            virtualMap,
            shapeBindings: [binding("orders", { freshnessFallback: "live" })],
         }),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      };
      const ran = await s.execute(ctxOf(), {
         pinned: s.pin(),
         viewManifest: undefined,
         admitted,
         prepared: { ...prepared, liveRunnable: live },
         answer: routedAnswer,
         governed: {
            runnable: failing,
            request: { ceiling: undefined },
            decision: { grafts: [], enforced: [] },
            compiledSource: "orders",
         },
      });
      expect(ran.run.result).toBe(result);
      expect(ran.answer.leg !== "live" && ran.answer.runFailed).toBe(true);
      expect(servedFromOf(ran.answer)).toBe("live_fallback");
      // The retry was governed in its own right, on the author's scope.
      expect(fake.governed[0]).toMatchObject({
         graftScope: undefined,
         routedPastEntryPointGate: false,
         bypassAlreadyNoted: true,
      });
   });

   // A destination catalog the worker lost answers live whatever the
   // fallback; a bare binder error (a misbinding) keeps the fallback.
   for (const [label, thrown, answersLive] of [
      [
         "a lost destination catalog answers live with no fallback declared",
         () =>
            new DuckLakeCatalogUnavailableError("credible", {
               cause: new Error(
                  'Binder Error: Catalog "credible" does not exist!',
               ),
            }),
         true,
      ],
      [
         "a bare missing-catalog binder error keeps a binding with no fallback failing",
         () => new Error('Binder Error: Catalog "credible" does not exist!'),
         false,
      ],
   ] as const) {
      it(`run: ${label}`, async () => {
         const result = { data: { rowCount: 1 } };
         const failing = {
            getPreparedResult: async () => {
               throw thrown();
            },
         } as unknown as QueryMaterializer;
         const live = {
            getPreparedResult: async () => ({
               resultExplore: { limit: undefined },
               connectionName: "duckdb",
            }),
            run: async () => result,
         } as unknown as QueryMaterializer;
         const s = stages(host([]).host);
         const routedAnswer: Answer = {
            leg: "served",
            considered: [{ kind: "served", outcome: "used" }],
            answer: answer({
               runnable: failing,
               virtualMap,
               shapeBindings: [binding("orders")],
            }),
            pastEntryPointGate: false,
            runFailed: false,
            databaseRead: new Set(),
         };
         const ran = s.execute(ctxOf(), {
            pinned: s.pin(),
            viewManifest: undefined,
            admitted,
            prepared: { ...prepared, liveRunnable: live },
            answer: routedAnswer,
            governed: {
               runnable: failing,
               request: { ceiling: undefined },
               decision: { grafts: [], enforced: [] },
               compiledSource: "orders",
            },
         });
         if (answersLive) {
            const done = await ran;
            expect(done.run.result).toBe(result);
            expect(servedFromOf(done.answer)).toBe("live_fallback");
         } else {
            await expect(ran).rejects.toThrow(/Catalog "credible"/);
         }
      });
   }

   it("run: only an answer a leg ran is rounded as live on Postgres rounds it, never a live answer or the live retry of a failed one", async () => {
      // 2^53 + 1, which live on Postgres answers as 2^53.
      const above = 9007199254740993n;
      const bigResult = () => ({
         _queryResult: {
            result: [{ big: above }],
            structs: [
               {
                  fields: [
                     { name: "big", type: "number", numberType: "bigint" },
                  ],
               },
            ],
         },
      });
      const runs = (result: unknown, dialect = "postgres") =>
         ({
            getPreparedQuery: async () => ({ dialect }),
            getPreparedResult: async () => ({
               resultExplore: { limit: undefined },
               connectionName: "duckdb",
            }),
            run: async () => result,
         }) as unknown as QueryMaterializer;
      const failing = {
         getPreparedResult: async () => {
            throw new Error("store down");
         },
      } as unknown as QueryMaterializer;
      const routed = (runnable: QueryMaterializer): Answer => ({
         leg: "served",
         considered: [{ kind: "served", outcome: "used" }],
         answer: answer({
            runnable,
            virtualMap,
            shapeBindings: [binding("orders", { freshnessFallback: "live" })],
         }),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      });
      const bigOf = async (
         governedRunnable: QueryMaterializer,
         liveRunnable: QueryMaterializer,
         ans: Answer,
      ) => {
         const s = stages(host([]).host);
         const ran = await s.execute(ctxOf(), {
            pinned: s.pin(),
            viewManifest: undefined,
            admitted,
            prepared: { ...prepared, liveRunnable },
            answer: ans,
            governed: {
               runnable: governedRunnable,
               request: { ceiling: undefined },
               decision: { grafts: [], enforced: [] },
               compiledSource: "orders",
            },
         } as never);
         return (ran.run.result as unknown as ReturnType<typeof bigResult>)
            ._queryResult.result[0].big;
      };
      // A leg's answer on a Postgres source: rounded.
      const served = bigResult();
      expect(
         await bigOf(runs(served), runs(bigResult()), routed(runs(served))),
      ).toBe(9007199254740992n);
      // The same on a dialect whose rounding is not measured: as it ran.
      const trino = bigResult();
      expect(
         await bigOf(
            runs(trino),
            runs(bigResult(), "trino"),
            routed(runs(trino)),
         ),
      ).toBe(above);
      // A live answer: as live ran it (a fake that did not round).
      const live = bigResult();
      expect(await bigOf(runs(live), runs(live), LIVE_ANSWER)).toBe(above);
      // A stored run that failed and was retried live: as the retry ran it.
      const retried = bigResult();
      expect(await bigOf(failing, runs(retried), routed(failing))).toBe(above);
   });

   it("run: each answer takes its own manifest or map", () => {
      const manifests = {
         pinned: "pinned",
         withoutRollups: "without rollups",
         live: "empty",
      };
      const routed = (
         leg: "view" | "rollup" | "served",
         extra: Partial<LegAnswer> = {},
      ): Answer => ({
         leg,
         considered: [],
         answer: answer(extra),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      });
      expect(runManifestOf(LIVE_ANSWER, manifests)).toBe("empty");
      expect(runManifestOf(routed("rollup"), manifests)).toBe("pinned");
      expect(runManifestOf(routed("view"), manifests)).toBe("without rollups");
      expect(runManifestOf(routed("served", { virtualMap }), manifests)).toBe(
         undefined,
      );
      expect(
         runManifestOf(
            { ...(routed("rollup") as object), runFailed: true } as Answer,
            manifests,
         ),
      ).toBe("empty");
   });

   it("report: servedFrom reads only the answer", () => {
      const routed = (
         leg: "view" | "rollup" | "served",
         extra: Partial<LegAnswer>,
      ): Answer => ({
         leg,
         considered: [],
         answer: answer(extra),
         pastEntryPointGate: false,
         runFailed: false,
         databaseRead: new Set(),
      });
      expect(servedFromOf(LIVE_ANSWER)).toBeUndefined();
      expect(
         servedFromOf(routed("served", { tablesRead: [binding("orders")] })),
      ).toBe("database");
      expect(servedFromOf(routed("rollup", {}))).toBe("database");
      expect(
         servedFromOf({ ...LIVE_ANSWER, databaseRead: new Set(["a"]) }),
      ).toBe("database");
      expect(servedFromOf(routed("view", { virtualMap }))).toBe("database");
   });

   it("is extract whenever the run read an extract: alone, beside a database table, or after a stored run fell back", () => {
      expect(servedFromOf(LIVE_ANSWER, true)).toBe("extract");
      expect(
         servedFromOf({ ...LIVE_ANSWER, databaseRead: new Set(["a"]) }, true),
      ).toBe("extract");
      const served: Answer = {
         leg: "served",
         considered: [],
         answer: answer({ tablesRead: [binding("orders")] }),
         pastEntryPointGate: false,
         runFailed: true,
         databaseRead: new Set(),
      };
      expect(servedFromOf(served)).toBe("live_fallback");
      expect(servedFromOf(served, true)).toBe("extract");
      expect(servedFromOf(LIVE_ANSWER, false)).toBeUndefined();
   });
});

describe("the path report of a query that read extracts", () => {
   const read = {
      target: "credible.orders",
      address: "orders__x0000000000000001",
      physicalTableName: "orders__x0000000000000001__g1",
      generation: 1,
      snapshot: 7,
   } as never;

   it("lists the database table that answered beside the extracts, without its dataAsOf or what it was measured on", () => {
      expect(
         servedByExtracts(
            {
               kind: "materialized",
               tableId: "database:credible.main.kept",
               tier: "database",
               origin: "materialize",
               dataAsOf: "2026-12-04T00:00:00.000Z",
               via: "served_copy",
               measuredOn: "table",
               tableSql: "SELECT * FROM kept",
            },
            [read],
            "published",
         ),
      ).toEqual({
         kind: "extract",
         extracts: [read],
         tableId: "database:credible.main.kept",
         tier: "database",
         origin: "materialize",
         via: "served_copy",
         tableSql: "SELECT * FROM kept",
         mode: "published",
      });
   });

   it("is the extract report alone when a stored attempt fell back live", () => {
      expect(
         servedByExtracts(
            {
               kind: "materialized",
               tableId: "database:credible.main.kept",
               tier: "database",
               measuredOn: "live",
               tableSql: "SELECT * FROM kept",
            },
            [read],
            undefined,
         ),
      ).toEqual({ kind: "extract", extracts: [read] });
   });

   it("is the report as it was when no extract was read", () => {
      const live = { kind: "live" as const };
      expect(servedByExtracts(live, [], undefined)).toBe(live);
      expect(servedByExtracts(live, undefined, undefined)).toBe(live);
   });
});
