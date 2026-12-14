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
import { type Binding, pin, type Snapshot } from "../domain/binding";
import { explanationOfDecline, LegDecline } from "../domain/leg_decline";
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
/** The default bound: twice the window. */
const BOUND = 2 * WINDOW;
/** One millisecond past the last instant the bound still reads. */
const LAPSED = new Date(BUILT_MS + BOUND * 1000 + 1);
/** Past the window and within the bound: still read, marked stale. */
const INSIDE = new Date(BUILT_MS + BOUND * 1000);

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

function snapshotOf(bindings: Binding[]): Snapshot {
   return { bindings, entries: {} } as unknown as Snapshot;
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
): Promise<{ decline: unknown; original: LegDecline }> {
   const original = notServed();
   const decline = await serve().staleDeclineFor(
      original,
      author(query),
      pin(snapshotOf(bindings), at),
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

   it("keeps the decline when every table is within its bound, past its window included", async () => {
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
      expect(d.message).toBe(
         "a table on the queried source's chain is past its freshness bound",
      );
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

   it("keeps the decline with no window", async () => {
      const { decline, original } = await judged(
         [binding({ source: "base", freshnessWindowSeconds: undefined })],
         LAPSED,
      );
      expect(decline).toBe(original);
   });

   it("is stale with a window and no anchor: a missing dataAsOf reads as the epoch", async () => {
      const { decline } = await judged(
         [binding({ source: "base", freshAsOf: undefined })],
         LAPSED,
      );
      expect(isStale(decline)).toBe(true);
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

   it('expires the retired fallback="stale_ok" at the bound like any other', async () => {
      const { decline } = await judged(
         [binding({ source: "base", freshnessFallback: "stale_ok" })],
         LAPSED,
      );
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

   it("lapses one millisecond past the bound's end (twice the window), not at it, and not at the window", () => {
      expect(readsLapsedAt([b()], at(WINDOW * 1000 + 1))).toBe(false);
      expect(readsLapsedAt([b()], at(BOUND * 1000))).toBe(false);
      expect(readsLapsedAt([b()], at(BOUND * 1000 + 1))).toBe(true);
      expect(readsLapsedAt([b()], at(0))).toBe(false);
   });

   it("lapses at a stamped freshness.max", () => {
      const max = b({ freshnessMaxSeconds: WINDOW + 5 });
      expect(readsLapsedAt([max], at((WINDOW + 5) * 1000))).toBe(false);
      expect(readsLapsedAt([max], at((WINDOW + 5) * 1000 + 1))).toBe(true);
   });

   it("never lapses with no window; lapses at once with no anchor or an unreadable one; the retired stale_ok lapses at the bound", () => {
      const late = at(10 * 365 * 24 * 3600 * 1000);
      expect(
         readsLapsedAt([b({ freshnessWindowSeconds: undefined })], late),
      ).toBe(false);
      // A missing or unreadable anchor is the epoch: lapsed even at build.
      for (const unanchored of [
         b({ freshAsOf: undefined }),
         b({ freshAsOf: "not a date" }),
      ]) {
         expect(readsLapsedAt([unanchored], at(0))).toBe(true);
      }
      expect(readsLapsedAt([b({ freshnessFallback: "stale_ok" })], late)).toBe(
         true,
      );
   });

   it("is any of the bindings, and none of an empty list", () => {
      const fresh = b({ freshnessWindowSeconds: 3600 });
      expect(readsLapsedAt([fresh, b()], at(BOUND * 1000 + 1))).toBe(true);
      expect(readsLapsedAt([fresh], at(BOUND * 1000 + 1))).toBe(false);
      expect(readsLapsedAt([], at(BOUND * 1000 + 1))).toBe(false);
   });
});
