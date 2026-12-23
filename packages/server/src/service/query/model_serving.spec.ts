// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query pipeline over a fake leg list, one test per stage: each stage is
 * driven with fake legs, a fake governor and fake runnables, so what is
 * pinned in is what flows out of the stage and nothing reads a warehouse.
 */

import type {
   ModelDef,
   QueryMaterializer,
   VirtualMap,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   type Binding,
   makeSnapshot,
   type Pinned,
} from "../materialization/domain/binding";
import { LegDecline } from "../materialization/domain/leg_decline";
import type { BuildManifest } from "../materialization/domain/types";
import type { GraftScope } from "../governance/gate_classification";
import {
   type Answer,
   type Leg,
   type LegAnswer,
   LIVE_ANSWER,
   runManifestOf,
   servedFromOf,
} from "../materialization/serve/leg";
import {
   AccessDeniedError,
   extractUnavailable,
   internalErrorToHttpError,
   InvalidQueryRequestError,
   SourceRefusedError,
} from "../../errors";
import { classifyToolError } from "../../mcp/handler_utils";
import {
   extractUnavailableFinding,
   tableExpiredFinding,
} from "../inputs/binding_check";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { DuckLakeCatalogUnavailableError } from "../duckdb/ducklake_catalog_unavailable";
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
   governOrLive(
      ctx: unknown,
      admitted: unknown,
      prepared: unknown,
      answer: Answer,
      pinned: Pinned,
      servedCopy: unknown,
   ): Promise<{ answer: Answer; unproven: readonly unknown[] }>;
   noteUnproven(ctx: unknown, unproven: unknown): void;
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
            s.governOrLive(ctx, admitted, prepared, routedAnswer, s.pin(), {}),
         ).rejects.toBeInstanceOf(AccessDeniedError);
         await expect(
            s.governOrLive(ctx, admitted, prepared, LIVE_ANSWER, s.pin(), {}),
         ).rejects.toBeInstanceOf(AccessDeniedError);
         expect(
            await harness.collectAttributes("publisher_query_route_total"),
         ).toEqual([{ leg: "rollup", outcome: "denied", reason: "NONE" }]);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   describe("govern: a stored answer refused, whose query another admits", () => {
      const unproven = AccessDeniedError.inheritedFilterUnverified(
         "orders",
         "unresolved_declaration",
      );
      interface Asked {
         alreadyCounted?: boolean;
         unfollowedIsRetried?: boolean;
      }
      /**
       * Governs a rollup's answer with `refusal`, on a file exporting
       * `orders`, over a served copy answering only when `next` is given:
       * with its own refusal, or `proven`.
       */
      const governing = async (
         refusal: Error,
         {
            request = {},
            extra = {},
            next,
            ownTable,
         }: {
            request?: Record<string, unknown>;
            extra?: Partial<Binding>;
            next?: "proven" | Error;
            /** `orders` declares a stored table of its own, in this state. */
            ownTable?: "ready" | "unbuilt";
         } = {},
      ) => {
         const seen: Pinned[] = [];
         const orders = {
            type: "table",
            name: "orders",
            sourceID: "orders@m",
            fields: [],
            ...(ownTable
               ? { annotations: { notes: [{ text: "#(materialize)\n" }] } }
               : {}),
         };
         const modelDef = {
            exports: ["orders"],
            contents: { orders },
         } as unknown as ModelDef;
         const fake = host(
            [
               // Before the rollup: never tried again.
               fakeLeg("view", { answers: answer() }, seen),
               fakeLeg("rollup", { answers: answer() }, seen),
               fakeLeg(
                  "served",
                  next
                     ? { answers: answer({ runnable: runnable("served") }) }
                     : {},
                  seen,
               ),
            ],
            {
               modelDef: () => modelDef,
               snapshot: () =>
                  makeSnapshot(
                     ownTable === "ready"
                        ? [
                             binding("orders", {
                                kind: "materialize",
                                sourceIDs: ["orders@m"],
                             } as Partial<Binding>),
                          ]
                        : [],
                     {},
                  ),
               servingHost: () =>
                  ({ materializedTables: () => undefined }) as never,
            },
         );
         const requests: Asked[] = [];
         const serving = new ModelServing({
            ...fake.host,
            governor: {
               ...(fake.host.governor as object),
               // The declared name a renamed export hides.
               resolveAuthorizeSourceFromRunnable: async () => "orders_raw",
               govern: async (asked: Asked, target: { runnable: unknown }) => {
                  requests.push(asked);
                  const { tag } = target.runnable as { tag: string };
                  if (tag === "routed") throw refusal;
                  if (tag === "served" && next instanceof Error) throw next;
                  return {
                     runnable: target.runnable,
                     decision: { grafts: [], enforced: [] },
                  };
               },
            },
         } as unknown as ModelServingHost);
         const s = serving as unknown as Stages;
         const ctx = ctxOf(request);
         let considered: unknown;
         const outcome = await s
            .governOrLive(
               ctx,
               admitted,
               {
                  ...prepared,
                  liveRunnable: {
                     ...runnable("live"),
                     getPreparedQuery: async () => ({
                        _query: { structRef: "orders", pipeline: [] },
                        _modelDef: modelDef,
                     }),
                  } as unknown as QueryMaterializer,
               },
               {
                  leg: "rollup",
                  considered: [
                     {
                        kind: "view",
                        outcome: "skipped",
                        reason: "not_applicable",
                     },
                     { kind: "rollup", outcome: "used" },
                  ],
                  answer: answer({
                     shapeBindings: [binding("orders_raw", extra)],
                  }),
                  pastEntryPointGate: false,
                  runFailed: false,
                  databaseRead: new Set(),
               },
               s.pin(),
               {},
            )
            .then(
               (decided) => {
                  for (const u of decided.unproven) s.noteUnproven(ctx, u);
                  considered = decided.answer.considered.map((c) => [
                     c.kind,
                     c.outcome,
                     c.code ?? c.reason,
                  ]);
                  return decided.answer.leg;
               },
               (error: unknown) => error,
            );
         return {
            outcome,
            requests,
            considered,
            reported: serving.unprovenAnswers(),
         };
      };
      const flags = (requests: readonly Asked[]) =>
         requests.map((q) => [q.alreadyCounted, q.unfollowedIsRetried]);

      it("goes on to the next leg, which answers before live does", async () => {
         const { outcome, requests, considered, reported } = await governing(
            unproven,
            { next: "proven" },
         );
         expect(outcome).toBe("served");
         expect(considered).toEqual([
            ["view", "skipped", "not_applicable"],
            ["rollup", "skipped", "rollup_access_unproven"],
            ["served", "used", undefined],
         ]);
         expect(flags(requests)).toEqual([
            [false, true],
            [true, true],
         ]);
         expect(reported).toEqual([{ leg: "rollup", queriedAs: "orders" }]);
      });

      it("goes live when no leg is left, counting admission once and the last refusal only", async () => {
         const { outcome, requests, reported } = await governing(unproven, {
            next: unproven,
         });
         expect(outcome).toBe("live");
         expect(flags(requests)).toEqual([
            [false, true],
            [true, true],
            [true, false],
         ]);
         expect(reported.map((u) => u.leg)).toEqual(["rollup", "served"]);
      });

      it.each([
         // Its own table is ready, and is the one unproven: the 403.
         ["ready", unproven, unproven],
         // It is ready and declined the query: live, as with no rollup.
         ["ready", undefined, "live"],
         // It is not ready: on to live, where the 409 is raised.
         ["unbuilt", unproven, "live"],
         // It declares none.
         [undefined, unproven, "live"],
      ] as const)(
         "an index query, its own table %s and the served copy answering %p",
         async (ownTable, next, expected) => {
            const { outcome } = await governing(unproven, {
               request: { queryMetadataInput: { queryClass: "index" } },
               ownTable,
               next,
            });
            expect(outcome).toBe(expected);
         },
      );

      it("stops at a later leg's own refusal", async () => {
         const refused = AccessDeniedError.forSource("orders", "lock");
         const { outcome, requests } = await governing(unproven, {
            next: refused,
         });
         expect(outcome).toBe(refused);
         expect(requests).toHaveLength(2);
      });

      it.each([
         ["a lock", AccessDeniedError.forSource("orders", "lock")],
         ["a row filter", AccessDeniedError.forSource("orders", "row_filter")],
         [
            "a filter found to read another field",
            AccessDeniedError.inheritedFilterUnverified(
               "orders",
               "redefined_field",
            ),
         ],
         [
            "a check that itself failed",
            AccessDeniedError.inheritedFilterUnverified(
               "orders",
               "check_failed",
            ),
         ],
         ["a programming error", new TypeError("x is undefined")],
      ])("stays refused by %s", async (_name, refusal) => {
         const { outcome, requests, reported } = await governing(refusal);
         expect(outcome).toBe(refusal);
         expect(requests).toHaveLength(1);
         expect(reported).toEqual([]);
      });

      it("where a table it read refuses live, tries the next leg, and stays refused without one", async () => {
         const extra = { freshnessFallback: "refuse" } as const;
         expect(
            (await governing(unproven, { extra, next: "proven" })).outcome,
         ).toBe("served");
         const { outcome, requests, reported } = await governing(unproven, {
            extra,
         });
         expect(outcome).toBe(unproven);
         // Governed again with nothing to follow it, so the denial counts.
         expect(flags(requests)).toEqual([
            [false, true],
            [true, false],
         ]);
         expect(reported).toEqual([]);
      });

      it("reports the exported name the caller queried, never another", async () => {
         const reportedFor = async (request: Record<string, unknown>) =>
            (await governing(unproven, { request })).reported;
         const named = [{ leg: "rollup", queriedAs: "orders" }] as const;
         expect(await reportedFor({})).toEqual(named);
         expect(
            await reportedFor({
               query: undefined,
               sourceName: "orders",
               queryName: "by_day",
            }),
         ).toEqual(named);
         expect(
            await reportedFor({
               query: "source: mine is orders extend {}\nrun: mine -> by_day",
            }),
         ).toEqual([{ leg: "rollup" }]);
      });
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
            // As govern() leaves it for a stored answer.
            request: { ceiling: undefined, unfollowedIsRetried: true },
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
         alreadyCounted: true,
         // Its refusal is final, so it is counted and logged as a denial.
         unfollowedIsRetried: false,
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
                  'Catalog Error: Table with name "credible.main.t" does not exist because schema "credible.main" does not exist.',
               ),
            }),
         true,
      ],
      [
         "a bare missing-catalog binder error keeps a binding with no fallback failing",
         () =>
            new Error(
               'Catalog Error: Table with name "credible.main.t" does not exist because schema "credible.main" does not exist.',
            ),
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
            await expect(ran).rejects.toThrow(/schema "credible\.main"/);
         }
      });
   }

   it("run: an extract past its bound refused as its statement is admitted answers its 409 SOURCE_REFUSED, never a 400", async () => {
      // As ExtractBoundConnection's admit throws it from inside the run.
      const refused = new SourceRefusedError(
         "duckdb.orders",
         tableExpiredFinding(
            "duckdb.orders",
            { environment: "e", package: "p" },
            new Date(0),
         ),
      );
      const live = {
         getPreparedResult: async () => ({
            resultExplore: { limit: undefined },
            connectionName: "duckdb",
         }),
         run: async () => {
            throw refused;
         },
      } as unknown as QueryMaterializer;
      const s = stages(host([]).host);
      const ran = s.execute(ctxOf(), {
         pinned: s.pin(),
         viewManifest: undefined,
         admitted,
         prepared: { ...prepared, liveRunnable: live },
         answer: LIVE_ANSWER,
         governed: {
            runnable: live,
            request: { ceiling: undefined },
            decision: { grafts: [], enforced: [] },
            compiledSource: "orders",
         },
      });
      await expect(ran).rejects.toBe(refused);
   });

   for (const [reason, code, finding] of [
      ["EXTRACT_REFUSED", "extract-type-unmapped", "extract-type-unmapped"],
      ["EXTRACT_AWAITING_BUILD", undefined, "load-table-unbuilt"],
   ] as const) {
      it(`run: an extract whose reader is refused (${reason}) answers 409 SOURCE_REFUSED through the query path, with its finding and no detail`, async () => {
         // As ExtractBoundConnection's admit throws it from inside the run.
         const refused = extractUnavailable(
            reason,
            "duckdb.orders",
            { modelPath: "m.malloy", queryName: "orders_extract" },
            extractUnavailableFinding(
               reason,
               "duckdb.orders",
               code,
               { environment: "e", package: "p" },
               new Date(),
            ),
            undefined,
            code ? { findingCode: code } : {},
         );
         const live = {
            getPreparedResult: async () => ({
               resultExplore: { limit: undefined },
               connectionName: "duckdb",
            }),
            run: async () => {
               throw refused;
            },
         } as unknown as QueryMaterializer;
         const s = stages(host([]).host);
         const error = await s
            .execute(ctxOf(), {
               pinned: s.pin(),
               viewManifest: undefined,
               admitted,
               prepared: { ...prepared, liveRunnable: live },
               answer: LIVE_ANSWER,
               governed: {
                  runnable: live,
                  request: { ceiling: undefined },
                  decision: { grafts: [], enforced: [] },
                  compiledSource: "orders",
               },
            })
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         const http = internalErrorToHttpError(error as Error, { log: false });
         expect([http.status, http.json.reason]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
         expect(http.json).not.toHaveProperty("detail");
         expect(http.json.finding?.code).toBe(finding);
         // The MCP advice still says not to rewrite the query.
         expect(
            classifyToolError("query", "m.malloy", error).suggestions[0],
         ).toContain("Do not rewrite it");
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

   it("keeps the stale marker of a table read past its window beside the extracts", () => {
      expect(
         servedByExtracts(
            {
               kind: "materialized",
               tableId: "database:credible.main.kept",
               tier: "database",
               stale: true,
            },
            [read],
            undefined,
         ),
      ).toMatchObject({ kind: "extract", stale: true });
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
