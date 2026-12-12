// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Stored tables under the binding contract (docs/inputs.md, §5, "A source is
 * refused only when no binding satisfies its contract" and "Expiry is a
 * contract break"; inputs PR 2b, I8): a stored table within its freshness
 * bound keeps serving over a refused upstream; past its bound, a `live`
 * fallback answers live only over a bound upstream, and `refuse` (and the
 * retired `stale_ok`) refuses with `load-table-expired`. A stored answer
 * whose fallback refuses is never retried on the warehouse when its store
 * fails, a rollup over such a base included.
 *
 * Driven on the query pipeline's refusal stage with a fake host, so nothing
 * reads a warehouse.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { SourceRefusedError } from "../errors";
import { inputKey } from "./governance/ir/column_reads";
import type { InputVerdict } from "./inputs/refusal";
import {
   type Binding,
   makeSnapshot,
   pin,
   type Pinned,
} from "./materialization/domain/binding";
import type { FreshnessManifest } from "./materialization/domain/types";
import { type Answer, canDegradeToLive } from "./materialization/serve/leg";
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
      servingHost: () => ({ materializedTables: () => undefined }),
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
   answerRefusesLive(answer: Answer, pinned: Pinned): boolean;
}

const stage = (verdicts?: ReadonlyMap<string, InputVerdict>) =>
   new ModelServing(hostOf(verdicts)) as unknown as Stage;

const ctx = { request: { query: "run: orders -> { aggregate: n }" } };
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

   for (const fallback of ["refuse", "stale_ok"] as const) {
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

   it("refuses a database entry on the queried source's chain the same way", async () => {
      const entries: FreshnessManifest = {
         addr_orders: {
            tableName: "t_orders",
            dataAsOf: ago(9000),
            freshnessWindowSeconds: 3600,
            freshnessFallback: "refuse",
         },
      };
      const host = {
         ...hostOf(undefined),
         servingHost: () => ({
            materializedTables: () => ({
               planned: new Map([
                  ["orders@m", { sourceEntityId: "addr_orders" }],
               ]),
            }),
         }),
      } as unknown as ModelServingHost;
      const pinned = pin(makeSnapshot([], entries), NOW);
      await expect(
         (new ModelServing(host) as unknown as Stage).assertNotRefused(
            ctx,
            prepared,
            LIVE,
            pinned,
            {},
         ),
      ).rejects.toBeInstanceOf(SourceRefusedError);
   });
});

describe("a stored answer whose fallback refuses live", () => {
   const failed = new Error("the store failed");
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
      },
      pastEntryPointGate: false,
      runFailed: false,
      databaseRead: new Set(),
   });

   it("is never retried on the warehouse: a rollup whose store fails over a base declared refuse", () => {
      const base = table(60, "refuse");
      const pinned = pin(makeSnapshot([base]), NOW);
      const answer = rollupOver(base);
      const refuses = stage().answerRefusesLive(answer, pinned);
      expect(refuses).toBe(true);
      expect(
         canDegradeToLive(answer, failed, {
            hasLiveRunnable: true,
            aborted: false,
            refusesLive: refuses,
         }),
      ).toBe(false);
   });

   it("a rollup over a live base still degrades, as before", () => {
      const base = table(60, "live");
      const pinned = pin(makeSnapshot([base]), NOW);
      const answer = rollupOver(base);
      const refuses = stage().answerRefusesLive(answer, pinned);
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
