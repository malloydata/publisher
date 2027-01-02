// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";

import {
   type Binding,
   EMPTY_SNAPSHOT,
   heldReadBinding,
   isBoundIn,
   makeSnapshot,
   pin,
} from "./binding";
import type { FreshnessManifest } from "./types";

// A fixed instant so age math is deterministic.
const NOW = new Date("2026-07-07T12:00:00.000Z");

/** dataAsOf `ageSeconds` before NOW. */
function asOf(ageSeconds: number): string {
   return new Date(NOW.getTime() - ageSeconds * 1000).toISOString();
}

function binding(sourceName: string, over: Partial<Binding> = {}): Binding {
   return {
      kind: "persist",
      tier: "database",
      sourceName,
      sourceIDs: [`${sourceName}@m`],
      connectionName: "warehouse",
      virtualHandle: `h_${sourceName}`,
      tablePath: `main.${sourceName}`,
      schema: [{ name: "x", type: "INTEGER" }],
      ...over,
   };
}

const window = (age: number, fallback?: "live" | "refuse") => ({
   freshAsOf: asOf(age),
   freshnessWindowSeconds: 3600,
   ...(fallback ? { freshnessFallback: fallback } : {}),
});

describe("pin", () => {
   // Window 1h, default bound 2h: fresh to 1h, stale to 2h, expired past.
   const fresh = binding("fresh", window(1800, "live"));
   const ungated = binding("ungated", { freshAsOf: asOf(999_999) });
   const staleLive = binding("stale_live", window(5400, "live"));
   const staleRefuse = binding("stale_refuse", window(5400, "refuse"));
   const expired = binding("expired", window(9000, "live"));
   const snapshot = makeSnapshot([
      fresh,
      ungated,
      staleLive,
      staleRefuse,
      expired,
   ]);

   it("reads fresh, un-gated and stale tables within their bound, whatever their fallback, and leaves expired ones out", () => {
      const pinned = pin(snapshot, NOW);
      expect(pinned.fresh.map((b) => b.sourceName)).toEqual([
         "fresh",
         "ungated",
         "stale_live",
         "stale_refuse",
      ]);
      expect(pinned.serves(staleLive)).toBe(true);
      expect(pinned.serves(staleRefuse)).toBe(true);
      expect(pinned.serves(expired)).toBe(false);
      // The marker the path report and access record carry.
      expect(pinned.isStale(staleLive)).toBe(true);
      expect(pinned.isStale(fresh)).toBe(false);
      expect(pinned.isStale(expired)).toBe(false);
   });

   it("answers a lookup as fresh, stale, expired or not built, by kind and sourceID", () => {
      const pinned = pin(snapshot, NOW);
      expect(pinned.tableFor("fresh@m", "persist")).toEqual({
         state: "fresh",
         binding: fresh,
      });
      expect(pinned.tableFor("stale_live@m", "persist")).toEqual({
         state: "stale",
         binding: staleLive,
      });
      expect(pinned.tableFor("expired@m", "persist")).toEqual({
         state: "expired",
         binding: expired,
      });
      // The kind is the plan's: a persist table is no rollup's.
      expect(pinned.tableFor("fresh@m", "rollup")).toEqual({
         state: "not_built",
      });
      expect(pinned.tableFor("nothing@m", "persist")).toEqual({
         state: "not_built",
      });
   });

   it("prefers a fresh table, then a stale one, when two store one source", () => {
      const again = binding("stale_live", { virtualHandle: "h_new" });
      const pinned = pin(makeSnapshot([staleLive, again]), NOW);
      expect(pinned.tableFor("stale_live@m", "persist")).toEqual({
         state: "fresh",
         binding: again,
      });
      const old = binding("stale_live", {
         ...window(9000),
         virtualHandle: "h_old",
      });
      expect(
         pin(makeSnapshot([old, staleLive]), NOW).tableFor(
            "stale_live@m",
            "persist",
         ),
      ).toEqual({ state: "stale", binding: staleLive });
   });

   it("is a function of the instant: a later pin of one snapshot reads less", () => {
      const later = new Date(NOW.getTime() + 2 * 3600 * 1000);
      expect(pin(snapshot, NOW).serves(fresh)).toBe(true);
      expect(pin(snapshot, later).serves(fresh)).toBe(false);
   });

   it("holds a binding to its stamped freshness.max over twice its window", () => {
      const bounded = binding("bounded", {
         ...window(4000),
         freshnessMaxSeconds: 3900,
      });
      expect(pin(makeSnapshot([bounded]), NOW).serves(bounded)).toBe(false);
   });

   it("pins the database entries as Malloy's build manifest, never undefined", () => {
      const entries: FreshnessManifest = {
         fresh: { tableName: "fresh_t", ...asOfEntry(1800, "live") },
         ungated: { tableName: "ungated_t", dataAsOf: asOf(999_999) },
         staleLive: { tableName: "stale_live_t", ...asOfEntry(5400, "live") },
         staleRefuse: {
            tableName: "stale_refuse_t",
            ...asOfEntry(5400, "refuse"),
         },
         expired: { tableName: "expired_t", ...asOfEntry(9000, "refuse") },
      };
      const pinned = pin(makeSnapshot([], entries), NOW);
      expect(pinned.hasEntries).toBe(true);
      expect(pinned.compilerManifest).toEqual({
         entries: {
            fresh: { tableName: "fresh_t" },
            ungated: { tableName: "ungated_t" },
            staleLive: { tableName: "stale_live_t" },
            staleRefuse: { tableName: "stale_refuse_t" },
         },
         strict: false,
      });
      const none = pin(EMPTY_SNAPSHOT, NOW);
      expect(none.hasEntries).toBe(false);
      expect(none.compilerManifest).toEqual({ entries: {}, strict: false });
   });

   it("evaluates each table once per pin, and the same pin answers alike every time", () => {
      const pinned = pin(snapshot, NOW);
      expect(pinned.fresh).toBe(pinned.fresh);
      expect(pinned.compilerManifest).toBe(pinned.compilerManifest);
   });
});

describe("makeSnapshot", () => {
   it("is frozen, and keeps the bindings array it is given", () => {
      const bindings = Object.freeze([binding("a")]);
      const snapshot = makeSnapshot(bindings);
      expect(Object.isFrozen(snapshot)).toBe(true);
      expect(snapshot.bindings).toBe(bindings);
      expect(snapshot.entries).toEqual({});
   });
});

function asOfEntry(age: number, fallback: "live" | "refuse") {
   return {
      dataAsOf: asOf(age),
      freshnessWindowSeconds: 3600,
      freshnessFallback: fallback,
   };
}

describe("heldReadBinding", () => {
   it("records each moved column by the type it holds now, for the gate policy", () => {
      const b = heldReadBinding("rollup", "acct_rollup", {
         tableName: "mz_acct_rollup",
         heldRead: {
            connectionName: "warehouse",
            columns: [
               { name: "org_id", type: "BIGINT" },
               { name: "acct", type: "DOUBLE", moved: true },
               {
                  name: "big",
                  type: "VARCHAR",
                  nativeType: "HUGEINT",
                  moved: true,
               },
            ],
         },
      } as never);
      expect(b?.retypedColumns).toEqual([
         { name: "acct", type: "DOUBLE" },
         { name: "big", type: "HUGEINT" },
      ]);
   });

   it("records none when no column moved", () => {
      const b = heldReadBinding("rollup", "acct_rollup", {
         tableName: "mz_acct_rollup",
         heldRead: {
            connectionName: "warehouse",
            columns: [{ name: "org_id", type: "BIGINT" }],
         },
      } as never);
      expect(b?.retypedColumns).toBeUndefined();
   });
});

it("names a bound table on its own connection alone", () => {
   const snapshot = makeSnapshot([binding("a")], { h_a: {}, h_b: {} } as never);
   expect(isBoundIn(snapshot, "warehouse", "h_a")).toBe(true);
   expect(isBoundIn(snapshot, "other", "h_a")).toBe(false);
   // An entry with no binding does not say its connection.
   expect(isBoundIn(snapshot, "other", "h_b")).toBe(true);
   expect(isBoundIn(snapshot, "warehouse", "h_c")).toBe(false);
});
