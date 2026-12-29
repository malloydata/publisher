// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Stored tables under the binding contract (docs/inputs.md, §5, "A source is
 * refused only when no binding satisfies its contract" and "Expiry is a
 * contract break"; inputs PR 2b, I8): a stored table within its freshness
 * bound keeps serving over a refused upstream; past its bound, a `live`
 * fallback answers live only over a bound upstream, and `refuse` refuses with `load-table-expired`. A stored answer
 * whose fallback refuses is never retried on the warehouse when its store
 * fails, a rollup over such a base included.
 *
 * Driven on the query pipeline's refusal stage with a fake host, so nothing
 * reads a warehouse.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   AccessDeniedError,
   InputCheckPendingError,
   SourceRefusedError,
} from "../../errors";
import { inputKey } from "../model/ir/column_reads";
import type { InputVerdict } from "../inputs/refusal";
import {
   type Binding,
   makeSnapshot,
   pin,
   type Pinned,
} from "../materialization/domain/binding";
import type { FreshnessManifest } from "../materialization/domain/types";
import { type Answer, canDegradeToLive } from "../materialization/serve/leg";
import { storeFailureFallbackOf } from "../materialization/domain/freshness";
import { QueryPrivileges } from "./model_query_request";
import { ModelServing, type ModelServingHost } from "./model_serving";

const NOW = new Date("2026-12-12T12:00:00.000Z");
const ago = (seconds: number) =>
   new Date(NOW.getTime() - seconds * 1000).toISOString();

/** The upstream `orders` reads: `duckdb.table('orders')`. */
const UPSTREAM = inputKey("duckdb", "orders");

const refusedUpstream: ReadonlyMap<string, InputVerdict> = new Map([
   [
      UPSTREAM,
      {
         connectionName: "duckdb",
         handle: "orders",
         verdict: "refused",
         reason: "refused",
         findings: [
            {
               id: "f",
               scope: "source",
               cause: "contract",
               code: "load-type-field-missing",
               severity: "error",
               message: "m",
               why: "w",
               phase: "load",
               detectedAt: NOW.toISOString(),
               detail: { connection: "duckdb", virtualName: "orders" },
            },
         ],
         at: NOW.toISOString(),
      },
   ],
]);

/** A compiled query over `orders`, which reads the upstream table. */
const MODEL_DEF = {
   name: "m",
   exports: [],
   contents: {
      orders: {
         type: "table",
         name: "orders",
         sourceID: "orders@m",
         tablePath: "orders",
         connection: "duckdb",
         dialect: "duckdb",
         fields: [{ name: "id", type: "number" }],
      },
   },
};

const live = {
   getPreparedQuery: async () => ({
      _query: { structRef: "orders", pipeline: [] },
      _modelDef: MODEL_DEF,
   }),
} as unknown as QueryMaterializer;

/** The served copy's compile: `orders` re-rooted on its stored table. */
const stored = {
   getPreparedQuery: async () => ({
      _query: {
         structRef: {
            type: "virtual",
            name: "addr_orders",
            connection: "duckdb",
            sourceID: "orders@m",
            fields: [],
         },
         pipeline: [],
      },
      _modelDef: { name: "m", exports: [], contents: {} },
   }),
} as unknown as QueryMaterializer;

/** `orders`'s stored table, 1h window, built `age` seconds ago. */
function table(
   age: number,
   fallback: Binding["freshnessFallback"] = "live",
): Binding {
   return {
      kind: "materialize",
      tier: "database",
      sourceName: "orders",
      sourceIDs: ["orders@m"],
      connectionName: "duckdb",
      virtualHandle: "addr_orders",
      tablePath: "t_orders",
      schema: [],
      freshAsOf: ago(age),
      freshnessWindowSeconds: 3600,
      freshnessFallback: fallback,
   };
}

function hostOf(
   verdicts: ReadonlyMap<string, InputVerdict> | undefined,
): ModelServingHost {
   return {
      packageName: "p",
      modelPath: "m.malloy",
      inputVerdicts: () => verdicts,
      modelDef: () => MODEL_DEF,
      servedCopy: () => ({}),
      servingHost: () => ({
         materializedTables: () => undefined,
         publishedNames: () => undefined,
         admitsSourceByName: () => true,
      }),
      governor: { govern: async (_: unknown, target: object) => target },
   } as unknown as ModelServingHost;
}

interface Stage {
   assertNotRefused(
      ctx: unknown,
      prepared: unknown,
      answer: Answer,
      pinned: Pinned,
      servedCopy: unknown,
   ): Promise<void>;
   bindingsStoodFor(
      ctx: unknown,
      answer: Answer,
      live: unknown,
      pinned: Pinned,
   ): Promise<readonly Binding[]>;
   answerRefusesLive(
      answer: Answer,
      pinned: Pinned,
      stoodFor: readonly Binding[],
   ): boolean;
   retryLive(
      ctx: unknown,
      governed: unknown,
      prepared: unknown,
      answer: Answer,
      runOptions: unknown,
      pinned: Pinned,
   ): Promise<unknown>;
}

const stage = (verdicts?: ReadonlyMap<string, InputVerdict>) =>
   new ModelServing(hostOf(verdicts)) as unknown as Stage;

const ctx = {
   request: { query: "run: orders -> { aggregate: n }" },
   target: { kind: "adhoc", query: "run: orders -> { aggregate: n }" },
   privileges: QueryPrivileges.none,
};
const prepared = { liveRunnable: live };

const LIVE: Answer = { leg: "live", considered: [], databaseRead: new Set() };
const served = (b: Binding): Answer => ({
   leg: "served",
   considered: [],
   answer: {
      runnable: stored,
      tablesRead: [b],
      shapeBindings: [b],
      virtualMap: undefined,
      graftScope: undefined,
   },
   pastEntryPointGate: false,
   runFailed: false,
   databaseRead: new Set(),
});

async function refusalOf(
   verdicts: ReadonlyMap<string, InputVerdict> | undefined,
   answer: Answer,
   pinned: Pinned,
): Promise<SourceRefusedError | undefined> {
   try {
      await stage(verdicts).assertNotRefused(ctx, prepared, answer, pinned, {});
      return undefined;
   } catch (err) {
      if (err instanceof SourceRefusedError) return err;
      throw err;
   }
}

describe("a stored table within its freshness bound", () => {
   it("keeps serving, marked stale, when its upstream input is refused", async () => {
      // 90 min old: past its 1h window, within its default 2h bound.
      const b = table(5400);
      const pinned = pin(makeSnapshot([b]), NOW);
      expect(pinned.serves(b)).toBe(true);
      expect(pinned.isStale(b)).toBe(true);
      expect(
         await refusalOf(refusedUpstream, served(b), pinned),
      ).toBeUndefined();
   });

   it("is refused when the query is answered live instead, over that refused upstream", async () => {
      const pinned = pin(makeSnapshot([table(5400)]), NOW);
      const refused = await refusalOf(refusedUpstream, LIVE, pinned);
      expect(refused?.finding.code).toBe("load-type-field-missing");
   });
});

describe("a stored table past its freshness bound", () => {
   it("refuses a failed stored read's live retry under refuse, before the warehouse is read", async () => {
      const pinned = pin(makeSnapshot([table(9000, "refuse")]), NOW);
      const refused = await stage()
         .retryLive(ctx, { request: {} }, prepared, LIVE, {}, pinned)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect((refused as SourceRefusedError).finding.code).toBe(
         "load-table-expired",
      );
   });

   it("under live, answers live over a bound upstream", async () => {
      const b = table(9000, "live");
      const pinned = pin(makeSnapshot([b]), NOW);
      expect(pinned.serves(b)).toBe(false);
      expect(await refusalOf(undefined, LIVE, pinned)).toBeUndefined();
   });

   it("under live, is refused over a refused upstream (D15)", async () => {
      const pinned = pin(makeSnapshot([table(9000, "live")]), NOW);
      const refused = await refusalOf(refusedUpstream, LIVE, pinned);
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect(refused?.finding.code).toBe("load-type-field-missing");
   });

   for (const fallback of ["refuse"] as const) {
      it(`under ${fallback}, answers 409 SOURCE_REFUSED with load-table-expired, upstream bound`, async () => {
         const pinned = pin(makeSnapshot([table(9000, fallback)]), NOW);
         const refused = await refusalOf(undefined, LIVE, pinned);
         expect(refused).toBeInstanceOf(SourceRefusedError);
         expect(refused?.finding).toMatchObject({
            code: "load-table-expired",
            cause: "origin",
            severity: "error",
            scope: "source",
         });
         expect(refused?.sourceName).toBe("orders");
      });
   }

   it("under refuse, still serves within the bound", async () => {
      const b = table(5400, "refuse");
      const pinned = pin(makeSnapshot([b]), NOW);
      expect(await refusalOf(undefined, served(b), pinned)).toBeUndefined();
   });

   it("refuses a database entry the plan lists as refusing, past its bound", async () => {
      const entries: FreshnessManifest = {
         addr_orders: {
            tableName: "t_orders",
            dataAsOf: ago(9000),
            freshnessWindowSeconds: 3600,
            freshnessFallback: "refuse",
         },
      };
      const pinned = pin(
         makeSnapshot(
            [],
            entries,
            undefined,
            undefined,
            undefined,
            undefined,
            REFUSING,
         ),
         NOW,
      );
      expect(await refusalOf(undefined, LIVE, pinned)).toBeInstanceOf(
         SourceRefusedError,
      );
   });
});

/** `orders`'s planned table refuses live (`Snapshot.refusing`); `built` once a manifest named it. */
const refusingOrders = (built: boolean) =>
   new Map([
      ["addr_orders", { sourceName: "orders", sourceIDs: ["orders@m"], built }],
   ]);
const REFUSING = refusingOrders(true);

const snapshotWith = (bindings: Binding[], built = true) =>
   makeSnapshot(
      bindings,
      {},
      undefined,
      undefined,
      undefined,
      undefined,
      refusingOrders(built),
   );

describe("a refusing stored table with no table serving", () => {
   it("refuses a query that reaches it only through a join", async () => {
      // `customers` joins `orders`; `orders`'s table expired under refuse.
      const joining = {
         getPreparedQuery: async () => ({
            _query: {
               structRef: {
                  type: "table",
                  name: "customers",
                  sourceID: "customers@m",
                  tablePath: "customers",
                  connection: "duckdb",
                  fields: [
                     {
                        type: "table",
                        name: "orders",
                        join: "many",
                        sourceID: "orders@m",
                        tablePath: "orders",
                        connection: "duckdb",
                        fields: [],
                     },
                  ],
               },
               pipeline: [],
            },
            _modelDef: { name: "m", exports: [], contents: {} },
         }),
      } as unknown as QueryMaterializer;
      const pinned = pin(snapshotWith([table(9000, "refuse")]), NOW);
      const refused = await stage()
         .assertNotRefused(ctx, { liveRunnable: joining }, LIVE, pinned, {})
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect((refused as SourceRefusedError).finding.code).toBe(
         "load-table-expired",
      );
   });

   it("refuses once its table is withdrawn for drift or an incompatibility (built, no binding left), load-table-withdrawn", async () => {
      const refused = await refusalOf(
         undefined,
         LIVE,
         pin(snapshotWith([], true), NOW),
      );
      expect(refused?.finding.code).toBe("load-table-withdrawn");
   });

   it("refuses before its first build with load-table-unbuilt", async () => {
      const refused = await refusalOf(
         undefined,
         LIVE,
         pin(snapshotWith([], false), NOW),
      );
      expect(refused?.finding.code).toBe("load-table-unbuilt");
   });

   it("serves within its bound, and leaves a query that does not reach it alone", async () => {
      const b = table(5400, "refuse");
      expect(
         await refusalOf(undefined, served(b), pin(snapshotWith([b]), NOW)),
      ).toBeUndefined();
      const elsewhere = {
         getPreparedQuery: async () => ({
            _query: {
               structRef: {
                  type: "table",
                  name: "other",
                  sourceID: "other@m",
                  tablePath: "other",
                  connection: "duckdb",
                  fields: [],
               },
               pipeline: [],
            },
            _modelDef: { name: "m", exports: [], contents: {} },
         }),
      } as unknown as QueryMaterializer;
      await expect(
         stage().assertNotRefused(
            ctx,
            { liveRunnable: elsewhere },
            LIVE,
            pin(snapshotWith([]), NOW),
            {},
         ),
      ).resolves.toBeUndefined();
   });

   it("fails closed when what the query reaches cannot be read", async () => {
      const unreadable = {
         getPreparedQuery: async () => {
            throw new Error("no compile");
         },
      } as unknown as QueryMaterializer;
      await expect(
         stage().assertNotRefused(
            ctx,
            { liveRunnable: unreadable },
            LIVE,
            pin(snapshotWith([]), NOW),
            {},
         ),
      ).rejects.toBeInstanceOf(SourceRefusedError);
   });
});

describe("a stored answer whose fallback refuses live", () => {
   const failed = new Error("the store failed");
   /** As a failed stored run asks it: with the tables the answer stood for. */
   const refusesLive = async (answer: Answer, pinned: Pinned) => {
      const serving = stage();
      const stoodFor = await serving.bindingsStoodFor(
         {},
         answer,
         undefined,
         pinned,
      );
      return serving.answerRefusesLive(answer, pinned, stoodFor);
   };
   const rollupOver = (base: Binding): Answer => ({
      leg: "rollup",
      considered: [],
      answer: {
         runnable: stored,
         tablesRead: undefined,
         shapeBindings: [],
         virtualMap: undefined,
         graftScope: undefined,
         rollupBaseSourceID: base.sourceIDs![0],
         // As the rollup leg resolves it (serve/leg.ts).
         storeFailureFallback: "base",
      },
      pastEntryPointGate: false,
      runFailed: false,
      databaseRead: new Set(),
   });

   it("is never retried on the warehouse: a rollup whose store fails over a base declared refuse", async () => {
      const base = table(60, "refuse");
      const pinned = pin(makeSnapshot([base]), NOW);
      const answer = rollupOver(base);
      const refuses = await refusesLive(answer, pinned);
      expect(refuses).toBe(true);
      expect(
         canDegradeToLive(answer, failed, {
            hasLiveRunnable: true,
            aborted: false,
            refusesLive: refuses,
         }),
      ).toBe(false);
   });

   it("is never retried on the warehouse: a rollup over a live base whose own entry declares refuse", async () => {
      const base = table(60, "live");
      // The rollup's own table, declared refuse.
      const own: Binding = {
         ...table(60, "refuse"),
         kind: "rollup",
         sourceName: "orders_rollup",
         sourceIDs: ["orders_rollup@m"],
         virtualHandle: "orders_rollup@m",
         tablePath: "t_orders_rollup",
      };
      const pinned = pin(makeSnapshot([base, own]), NOW);
      const routed = rollupOver(base);
      const answer: Answer = {
         ...routed,
         answer: {
            ...(routed as unknown as { answer: object }).answer,
            rollupMember: "orders_rollup",
            // As the rollup leg names its own table (serve/leg.ts).
            gateTablesRead: [
               {
                  tier: "database",
                  virtualHandle: "orders_rollup@m",
                  kind: "rollup",
               } as never,
            ],
         },
      } as unknown as Answer;
      const refuses = await refusesLive(answer, pinned);
      expect(refuses).toBe(true);
      expect(
         canDegradeToLive(answer, failed, {
            hasLiveRunnable: true,
            aborted: false,
            refusesLive: refuses,
         }),
      ).toBe(false);
   });

   it("a rollup over a live base still degrades, as before", async () => {
      const base = table(60, "live");
      const pinned = pin(makeSnapshot([base]), NOW);
      const answer = rollupOver(base);
      const refuses = await refusesLive(answer, pinned);
      expect(refuses).toBe(false);
      expect(
         canDegradeToLive(answer, failed, {
            hasLiveRunnable: true,
            aborted: false,
            refusesLive: refuses,
         }),
      ).toBe(true);
   });
});

/**
 * A persisted view, a persisted named query and a rollup cover a query
 * their leg declined only for want of a table (`*_not_built`, `*_stale`,
 * naming it): under `refuse` the live answer that would stand in for them is
 * refused, never run on the warehouse.
 */
describe("a refusing rollup, persisted view or persisted query with no table", () => {
   const ADDR = "addr_cover";
   const coverIs = (built: boolean) =>
      new Map([[ADDR, { sourceName: "cover", sourceIDs: ["cover@m"], built }]]);
   const liveAfter = (
      kind: "rollup" | "view" | "query",
      code: string,
   ): Answer => ({
      leg: "live",
      considered: [
         kind === "rollup"
            ? {
                 kind,
                 outcome: "skipped",
                 code,
                 members: { cover: { code, tableIds: [ADDR] } },
              }
            : { kind, outcome: "skipped", code, tableIds: [ADDR] },
      ] as never,
      databaseRead: new Set(),
   });
   const snapshotOf = (built: boolean, entries: FreshnessManifest = {}) =>
      makeSnapshot(
         [],
         entries,
         undefined,
         undefined,
         undefined,
         undefined,
         coverIs(built),
      );

   for (const kind of ["rollup", "view", "query"] as const) {
      it(`refuses the ${kind}'s query before its first build, load-table-unbuilt`, async () => {
         const refused = await refusalOf(
            undefined,
            liveAfter(kind, `${kind}_not_built`),
            pin(snapshotOf(false), NOW),
         );
         expect(refused?.finding.code).toBe("load-table-unbuilt");
         // Never the name that its table is held under.
         expect(refused?.sourceName).toBe(
            kind === "query" ? undefined : "orders",
         );
      });

      it(`refuses the ${kind}'s query past its bound, load-table-expired`, async () => {
         const refused = await refusalOf(
            undefined,
            liveAfter(kind, `${kind}_stale`),
            pin(
               snapshotOf(true, {
                  [ADDR]: {
                     tableName: "t_cover",
                     dataAsOf: ago(9000),
                     freshnessWindowSeconds: 3600,
                     freshnessFallback: "refuse",
                  },
               }),
               NOW,
            ),
         );
         expect(refused?.finding.code).toBe("load-table-expired");
      });
   }

   for (const kind of ["rollup", "view", "query"] as const) {
      it(`refuses the ${kind}'s query once its table is withdrawn, load-table-withdrawn`, async () => {
         // Built (the manifest named it), and the bind left it out.
         const refused = await refusalOf(
            undefined,
            liveAfter(kind, `${kind}_not_built`),
            pin(snapshotOf(true), NOW),
         );
         expect(refused?.finding.code).toBe("load-table-withdrawn");
      });
   }

   it("refuses a stored query over no named source by its name in its file, and not its text", async () => {
      const pinned = pin(
         makeSnapshot(
            [],
            {},
            undefined,
            undefined,
            undefined,
            undefined,
            new Map([
               [
                  ADDR,
                  {
                     sourceName: "asked",
                     sourceIDs: [],
                     query: { modelPath: "m.malloy", name: "asked" },
                     built: false,
                  },
               ],
            ]),
         ),
         NOW,
      );
      const asking = (target: object, modelPath = "m.malloy") =>
         (
            new ModelServing({
               ...hostOf(undefined),
               modelPath,
            } as ModelServingHost) as unknown as Stage
         )
            .assertNotRefused({ ...ctx, target }, prepared, LIVE, pinned, {})
            .then(
               () => undefined,
               (error: SourceRefusedError) => error.finding.code,
            );
      const byName = { kind: "named_query", queryName: "asked" };
      expect(await asking(byName)).toBe("load-table-unbuilt");
      expect(await asking(byName, "other.malloy")).toBeUndefined();
      expect(await asking({ ...byName, queryName: "fine" })).toBeUndefined();
      expect(
         await asking({ kind: "adhoc", query: "run: asked" }),
      ).toBeUndefined();
   });

   it("leaves a live fallback's covering table alone: the query answers live", async () => {
      const pinned = pin(makeSnapshot([], {}), NOW);
      expect(
         await refusalOf(
            undefined,
            liveAfter("view", "view_not_built"),
            pinned,
         ),
      ).toBeUndefined();
   });
});

/**
 * The store-failure fallback is resolved with the freshness, never read off
 * the kind (materialization architecture, divergence 11): a rollup falls to
 * its base, except under `refuse`.
 */
describe("a stored answer's store-failure fallback", () => {
   const servedOver = (b: Binding): Answer => ({
      leg: "served",
      considered: [],
      answer: {
         runnable: stored,
         tablesRead: [b],
         shapeBindings: [b],
         virtualMap: new Map() as never,
         graftScope: undefined,
      },
      pastEntryPointGate: false,
      runFailed: false,
      databaseRead: new Set(),
   });
   const rollupBinding = (fallback: Binding["freshnessFallback"]): Binding => ({
      ...table(60, fallback),
      kind: "rollup",
   });
   const opts = { hasLiveRunnable: true, aborted: false };
   const failed = new Error("the store failed");

   it("lets a rollup binding fall to its base under live, and never under refuse, with no kind check", () => {
      expect(
         canDegradeToLive(servedOver(rollupBinding("live")), failed, opts),
      ).toBe(true);
      expect(
         canDegradeToLive(servedOver(rollupBinding("refuse")), failed, opts),
      ).toBe(false);
   });

   it("refuses rather than degrades on a stored-schema error (drift) under refuse", () => {
      const drift = new Error(
         'Binder Error: Referenced column "amount" not found',
      );
      expect(
         canDegradeToLive(servedOver(table(60, "refuse")), drift, {
            ...opts,
            refusesLive: true,
         }),
      ).toBe(false);
      expect(canDegradeToLive(servedOver(table(60, "live")), drift, opts)).toBe(
         true,
      );
   });

   it("resolves the rule once: refuse refuses, a rollup falls to its base, live retries live, none returns the error", () => {
      expect(storeFailureFallbackOf("rollup", "refuse")).toBe("refuse");
      expect(storeFailureFallbackOf("rollup", undefined)).toBe("base");
      expect(storeFailureFallbackOf("materialize", "live")).toBe("live");
      expect(storeFailureFallbackOf("materialize", undefined)).toBeUndefined();
   });
});

describe("a query path that asks for a permit", () => {
   type Asked = Parameters<NonNullable<ModelServingHost["askPermit"]>>[0];
   type Answered = Awaited<
      ReturnType<NonNullable<ModelServingHost["askPermit"]>>
   >;
   const [refusing] = [...refusedUpstream.values()];
   const asking = (answer: Answered) => {
      const asked: Asked[] = [];
      const runs: boolean[] = [];
      const host = {
         ...hostOf(refusedUpstream),
         askPermit: async (compiled: Asked, how: { runs: boolean }) => {
            asked.push(compiled);
            runs.push(how.runs);
            return answer;
         },
      };
      return {
         asked,
         runs,
         host,
         stage: new ModelServing(host) as unknown as Stage,
      };
   };
   const b = table(60);
   const pinned = pin(makeSnapshot([b]), NOW);
   const PERMITTED = { permit: {} } as Answered;

   it("runs with a permit, whatever the verdicts of the load say", async () => {
      const { asked, runs, stage } = asking(PERMITTED);
      await stage.assertNotRefused(ctx, prepared, LIVE, pinned, {});
      expect(asked).toHaveLength(1);
      expect(runs).toEqual([true]);
      expect(asked[0].contents).toBe(MODEL_DEF.contents);
   });

   it("asks for what the answer itself reads, so a stored table waits for no input", async () => {
      const { asked, stage } = asking(PERMITTED);
      await stage.assertNotRefused(ctx, prepared, served(b), pinned, {});
      expect(asked[0].query).toMatchObject({
         structRef: { type: "virtual", name: "addr_orders" },
      });
   });

   it("answers 503 INPUT_CHECK_PENDING while an input waits, on a live retry too", async () => {
      const { stage } = asking({ waiting: true });
      for (const run of [
         () => stage.assertNotRefused(ctx, prepared, LIVE, pinned, {}),
         () =>
            stage.retryLive(ctx, { request: {} }, prepared, LIVE, {}, pinned),
      ]) {
         await expect(run()).rejects.toBeInstanceOf(InputCheckPendingError);
      }
   });

   it("asks nothing for a caller whom the access rules deny on the live retry", async () => {
      const { asked, host } = asking({ waiting: true });
      const denying = {
         govern: async () => {
            throw new AccessDeniedError("denied");
         },
      };
      // Past its bound, which refuses too: neither is heard of.
      const expired = pin(makeSnapshot([table(9000, "refuse")]), NOW);
      const denied = new ModelServing({
         ...host,
         governor: denying,
      } as unknown as ModelServingHost) as unknown as Stage;
      await expect(
         denied.retryLive(ctx, { request: {} }, prepared, LIVE, {}, expired),
      ).rejects.toBeInstanceOf(AccessDeniedError);
      expect(asked).toEqual([]);
   });

   it("answers 409 SOURCE_REFUSED with the finding it is given", async () => {
      const finding = refusing.findings[0];
      const { stage } = asking({ refused: finding });
      const error = await stage
         .assertNotRefused(ctx, prepared, LIVE, pinned, {})
         .then(
            () => undefined,
            (e: unknown) => e as SourceRefusedError,
         );
      expect(error).toBeInstanceOf(SourceRefusedError);
      expect(error?.finding).toBe(finding);
      expect(error?.sourceName).toBe("orders");
   });

   it("does not name the table of a query that is on a table itself", async () => {
      const structRef = { type: "table", name: "warehouse:t", as: undefined };
      const onTable = {
         liveRunnable: {
            getPreparedQuery: async () => ({
               _query: { structRef, pipeline: [] },
               _modelDef: MODEL_DEF,
            }),
         },
      };
      for (const answered of [
         { refused: refusing.findings[0] },
         { waiting: true },
      ] as Answered[]) {
         const { stage } = asking(answered);
         const error = await stage
            .assertNotRefused(ctx, onTable as never, LIVE, pinned, {})
            .then(
               () => undefined,
               (e: unknown) => e as SourceRefusedError,
            );
         expect(error?.message).toStartWith("This query ");
         expect(error?.message).not.toContain("warehouse:t");
      }
   });
});
