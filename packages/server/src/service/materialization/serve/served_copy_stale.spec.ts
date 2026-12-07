// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the served copy's stale decline: when a query the
 * served copy could not answer is reported as `served_copy_stale` (path
 * report reason `STALE`), when it keeps its own decline, and the instant a
 * table stops being read. Pins outcomes, so a refactor of where freshness is
 * decided must keep them.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type QueryMaterializer,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { variantsOf } from "../../query_serving";
import { type Binding, pin, type Snapshot } from "../domain/binding";
import { explanationOfDecline, LegDecline } from "../domain/leg_decline";
import type { LegAnswer } from "./leg";
import { readsLapsedAt } from "./served_copy_lanes";
import { ServedCopyServe } from "./served_copy_serve";

const connection = new DuckDBConnection("duckdb", ":memory:");
const runtime = new SingleConnectionRuntime({ connection });
afterAll(async () => {
   await connection.close();
});

const MODEL = `
source: base is duckdb.sql("SELECT 'a' AS cat, 1 AS amt")
source: daily is base extend { measure: total is amt.sum() }
source: other is duckdb.sql("SELECT 'b' AS cat, 2 AS amt")
`;

const BUILT = "2026-01-01T00:00:00.000Z";
const BUILT_MS = Date.parse(BUILT);
const WINDOW = 60;
/** One millisecond past the last instant the window still reads. */
const LAPSED = new Date(BUILT_MS + WINDOW * 1000 + 1);
const INSIDE = new Date(BUILT_MS + WINDOW * 1000);

/** One model load, so every query's sourceIDs match the bindings'. */
const loaded = runtime.loadModel(MODEL);
let modelDef: unknown;
let ids: Record<string, string>;

beforeAll(async () => {
   const model = await loaded.getModel();
   modelDef = model._modelDef;
   const contents = (
      modelDef as { contents: Record<string, { sourceID?: string }> }
   ).contents;
   ids = Object.fromEntries(
      ["base", "daily", "other"].map((n) => [n, contents[n].sourceID!]),
   );
});

function binding(over: Partial<Binding> & { source: string }): Binding {
   const { source, ...rest } = over;
   return {
      kind: "materialize",
      tier: "database",
      sourceName: source,
      sourceIDs: [ids[source]],
      connectionName: "duckdb",
      virtualHandle: `addr_${source}_${rest.kind ?? "materialize"}`,
      tablePath: `t_${source}`,
      schema: [],
      freshAsOf: BUILT,
      freshnessWindowSeconds: WINDOW,
      freshnessFallback: "live",
      ...rest,
   } as Binding;
}

function snapshotOf(
   bindings: Binding[],
   withdrawn?: string[],
   withdrawnUnread?: string[],
): Snapshot {
   return {
      bindings,
      entries: {},
      ...(withdrawn ? { withdrawn: new Set(withdrawn) } : {}),
      ...(withdrawnUnread ? { withdrawnUnread: new Set(withdrawnUnread) } : {}),
   } as unknown as Snapshot;
}

function serve(): ServedCopyServe {
   return new ServedCopyServe({
      modelPath: () => "m.malloy",
      modelDef: () => modelDef,
   } as never);
}

function author(query: string): QueryMaterializer {
   return loaded.loadQuery(query);
}

const notServed = () =>
   new LegDecline("served_copy_not_served", "the copy cannot answer it");

/** `staleDeclineFor` for a `served_copy_not_served` decline. */
async function judged(
   bindings: Binding[],
   at: Date,
   query = "run: daily -> { aggregate: total }",
   withdrawn?: string[],
): Promise<{ decline: unknown; original: LegDecline }> {
   const original = notServed();
   const decline = await serve().staleDeclineFor(
      original,
      author(query),
      pin(snapshotOf(bindings, withdrawn), at),
   );
   return { decline, original };
}

function isStale(decline: unknown): boolean {
   return decline instanceof LegDecline && decline.code === "served_copy_stale";
}

describe("staleDeclineFor", () => {
   it("returns any error that is not a served_copy_not_served decline as it is", async () => {
      const pinned = pin(snapshotOf([binding({ source: "base" })]), LAPSED);
      const plain = new Error("boom");
      const timeZone = new LegDecline("served_copy_time_zone");
      expect(
         await serve().staleDeclineFor(
            plain,
            author("run: base -> { select: cat }"),
            pinned,
         ),
      ).toBe(plain);
      expect(
         await serve().staleDeclineFor(
            timeZone,
            author("run: base -> { select: cat }"),
            pinned,
         ),
      ).toBe(timeZone);
      expect(
         await serve().staleDeclineFor(
            "text",
            author("run: base -> { select: cat }"),
            pinned,
         ),
      ).toBe("text");
   });

   it("keeps the decline when every table is inside its window", async () => {
      const { decline, original } = await judged(
         [binding({ source: "base" })],
         INSIDE,
      );
      expect(decline).toBe(original);
   });

   it("is served_copy_stale, reason STALE, when a lapsed table stores a source on the queried source's chain", async () => {
      // `daily` extends `base`: base's table lapsed, so daily's chain is stale.
      const { decline } = await judged([binding({ source: "base" })], LAPSED);
      expect(isStale(decline)).toBe(true);
      const d = decline as LegDecline;
      expect(d.reason).toBe("STALE");
      expect(d.callerDetail).toBeUndefined();
      expect(d.message).toBe("a table on the queried source's chain is stale");
      expect(explanationOfDecline(d)).toEqual({ code: "served_copy_stale" });
   });

   it("is stale for the queried source's own lapsed table", async () => {
      const { decline } = await judged(
         [binding({ source: "base" })],
         LAPSED,
         "run: base -> { select: cat }",
      );
      expect(isStale(decline)).toBe(true);
   });

   it("keeps the decline when the lapsed table is off the queried source's chain", async () => {
      const { decline, original } = await judged(
         [binding({ source: "other" })],
         LAPSED,
      );
      expect(decline).toBe(original);
   });

   it("is stale when one of several tables on the chain lapsed and another is fresh", async () => {
      const { decline } = await judged(
         [
            binding({ source: "base" }),
            binding({
               source: "daily",
               freshAsOf: LAPSED.toISOString(),
            }),
         ],
         LAPSED,
      );
      expect(isStale(decline)).toBe(true);
   });

   it('keeps the decline past the window under fallback="stale_ok", or with no window', async () => {
      for (const b of [
         binding({ source: "base", freshnessFallback: "stale_ok" }),
         binding({ source: "base", freshnessWindowSeconds: undefined }),
         binding({ source: "base", freshAsOf: undefined }),
      ]) {
         const { decline, original } = await judged([b], LAPSED);
         expect(decline).toBe(original);
      }
   });

   it("considers only a source's own table: a lapsed rollup or persisted view/query table keeps the decline", async () => {
      for (const kind of ["rollup", "view", "query"] as const) {
         const { decline, original } = await judged(
            [binding({ source: "base", kind })],
            LAPSED,
         );
         expect(decline).toBe(original);
      }
   });

   it('reads a #@ persist table ("persist" kind) as the served copy\'s own', async () => {
      const { decline } = await judged(
         [binding({ source: "base", kind: "persist" })],
         LAPSED,
      );
      expect(isStale(decline)).toBe(true);
   });

   it("does not call a withdrawn table inside its window stale: the pin's fresh list keeps it", async () => {
      const b = binding({ source: "base" });
      const { decline, original } = await judged([b], INSIDE, undefined, [
         b.virtualHandle,
      ]);
      expect(decline).toBe(original);
   });

   it("calls a withdrawn table past its window stale", async () => {
      const b = binding({ source: "base" });
      const { decline } = await judged([b], LAPSED, undefined, [
         b.virtualHandle,
      ]);
      expect(isStale(decline)).toBe(true);
   });

   it("keeps the decline when the author query cannot be read", async () => {
      const original = notServed();
      const broken = {
         getPreparedQuery: () => Promise.reject(new Error("no compile")),
      } as unknown as QueryMaterializer;
      expect(
         await serve().staleDeclineFor(
            original,
            broken,
            pin(snapshotOf([binding({ source: "base" })]), LAPSED),
         ),
      ).toBe(original);
   });
});

describe("readsLapsedAt", () => {
   const at = (ms: number) => BUILT_MS + ms;
   const b = (over: Partial<Binding> = {}) =>
      ({
         freshAsOf: BUILT,
         freshnessWindowSeconds: WINDOW,
         freshnessFallback: "live",
         ...over,
      }) as Binding;

   it("lapses one millisecond past the window's end, not at it", () => {
      expect(readsLapsedAt([b()], at(WINDOW * 1000))).toBe(false);
      expect(readsLapsedAt([b()], at(WINDOW * 1000 + 1))).toBe(true);
      expect(readsLapsedAt([b()], at(0))).toBe(false);
   });

   it("lapses a zero-second window one millisecond after its anchor", () => {
      const zero = b({ freshnessWindowSeconds: 0 });
      expect(readsLapsedAt([zero], at(0))).toBe(false);
      expect(readsLapsedAt([zero], at(1))).toBe(true);
   });

   it("never lapses with no window, no anchor, an unreadable anchor, or stale_ok", () => {
      const late = at(10 * 365 * 24 * 3600 * 1000);
      for (const never of [
         b({ freshnessWindowSeconds: undefined }),
         b({ freshAsOf: undefined }),
         b({ freshAsOf: "not a date" }),
         b({ freshnessFallback: "stale_ok" }),
      ]) {
         expect(readsLapsedAt([never], late)).toBe(false);
      }
   });

   it("treats an absent fallback as live", () => {
      expect(
         readsLapsedAt(
            [b({ freshnessFallback: undefined })],
            at(WINDOW * 1000 + 1),
         ),
      ).toBe(true);
   });

   it("is any of the bindings, and none of an empty list", () => {
      const fresh = b({ freshnessWindowSeconds: 3600 });
      expect(readsLapsedAt([fresh, b()], at(WINDOW * 1000 + 1))).toBe(true);
      expect(readsLapsedAt([fresh], at(WINDOW * 1000 + 1))).toBe(false);
      expect(readsLapsedAt([], at(WINDOW * 1000 + 1))).toBe(false);
   });
});

describe("a served answer that reads a withdrawn table", () => {
   /** The served variant's attempt, for an answer that read `read`. */
   async function attempt(snapshot: Snapshot, read: Binding): Promise<unknown> {
      const [variant] = variantsOf(
         [
            {
               kind: "served",
               applies: () => true,
               attempt: async () =>
                  ({
                     runnable: {} as never,
                     tablesRead: [read],
                  }) as unknown as LegAnswer,
            },
         ],
         { givens: undefined } as never,
         pin(snapshot, INSIDE),
         { modelPath: "m.malloy" },
      );
      try {
         await variant.attempt();
         return undefined;
      } catch (err) {
         return err;
      }
   }

   it("declines served_copy_stale when it was built from a changed upstream", async () => {
      const b = binding({ source: "base" });
      const err = await attempt(snapshotOf([b], [b.virtualHandle]), b);
      expect(isStale(err)).toBe(true);
      expect((err as LegDecline).reason).toBe("STALE");
   });

   it("declines served_copy_upstream_unread, not stale, when that upstream could not be read", async () => {
      const b = binding({ source: "base" });
      const err = await attempt(
         snapshotOf([b], [b.virtualHandle], [b.virtualHandle]),
         b,
      );
      expect(err).toBeInstanceOf(LegDecline);
      expect((err as LegDecline).code).toBe("served_copy_upstream_unread");
      expect((err as LegDecline).reason).toBe("NOT_SERVED");
   });
});
