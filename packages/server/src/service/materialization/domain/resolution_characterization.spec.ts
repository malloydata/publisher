// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Serving's resolution (the binding store at a query's pin) and a build's
// (its upstream pin), held side by side for every kind of upstream: a stored
// table within its window or stale within its bound, an extract, one refused,
// one withdrawn, one answered live, one carried past its bound, one this run
// built, and one a host's manifest instructed. The two paths differ on
// purpose (docs/design/stored-generations.md §5: freshness, the withdrawn and
// refusing marks, the pin's time); these rows say how, so a change to either
// is a deliberate one.

import { describe, expect, it } from "bun:test";

import { type Binding, makeSnapshot, pin, type RefusingTable } from "./binding";
import { pinBuild, type UpstreamFacts } from "./build_resolution";
import type { FreshnessManifest, ManifestEntry } from "./types";

const NOW = new Date("2026-07-07T12:00:00.000Z");

const asOf = (ageSeconds: number) =>
   new Date(NOW.getTime() - ageSeconds * 1000).toISOString();

/** A stored table's binding, `ageSeconds` old in a one-hour window. */
function binding(address: string, ageSeconds: number): Binding {
   return {
      kind: "persist",
      tier: "database",
      sourceName: address,
      sourceIDs: [`${address}@m`],
      connectionName: "wh",
      virtualHandle: address,
      tablePath: `main.${address}`,
      schema: [{ name: "x", type: "INTEGER" }],
      freshAsOf: asOf(ageSeconds),
      freshnessWindowSeconds: 3600,
   };
}

/** A database entry, `ageSeconds` old in a one-hour window (none: no `dataAsOf`). */
const entry = (address: string, ageSeconds?: number) => ({
   tableName: `main.${address}`,
   connectionName: "wh",
   ...(ageSeconds !== undefined ? { dataAsOf: asOf(ageSeconds) } : {}),
   freshnessWindowSeconds: 3600,
});

const refusing = (
   address: string,
   over: Partial<RefusingTable> = {},
): RefusingTable => ({
   sourceName: address,
   sourceIDs: [`${address}@m`],
   built: false,
   ...over,
});

/** An extract generation in a storage destination. */
const extract = (address: string) =>
   ({
      sourceEntityId: address,
      tableName: `lake.${address}`,
      destination: "lake",
      extract: { target: `lake.${address}`, address, generation: 1 },
   }) as unknown as ManifestEntry;

/**
 * Every upstream kind, by address. Serving reads them from a snapshot pinned
 * at {@link NOW}; a build reads the same addresses from its run's manifest.
 */
const SERVING = makeSnapshot(
   [
      binding("fresh", 60),
      binding("stale", 5400),
      { ...binding("stamped", 9000), freshnessFallback: "refuse" },
   ],
   {
      carried: entry("carried", 9000),
      carried_refuse: entry("carried_refuse", 9000),
      host: entry("host"),
   } as unknown as FreshnessManifest,
   undefined,
   undefined,
   undefined,
   [extract("ex")],
   new Map([
      ["unbuilt", refusing("unbuilt")],
      ["carried_refuse", refusing("carried_refuse", { built: true })],
      ["withdrawn", refusing("withdrawn", { built: true, withdrawn: true })],
      ["built_gone", refusing("built_gone", { built: true })],
   ]),
);

const FACTS: UpstreamFacts = {
   connectionsByAddress: {
      fresh: ["wh"],
      other: ["wh"],
      withdrawn: ["wh"],
      carried: ["wh"],
      own: ["wh"],
      host: ["wh"],
      moved: ["wh"],
      moved_other: ["wh"],
   },
};

/** The run's manifest: what it was seeded with, and what it built so far. */
const RUN: Record<string, ManifestEntry> = {
   fresh: entry("fresh", 60),
   stale: entry("stale", 5400),
   ex: extract("ex"),
   other: { ...entry("other", 60), connectionName: "other" },
   withdrawn: entry("withdrawn", 60),
   carried: entry("carried", 9000),
   carried_refuse: {
      ...entry("carried_refuse", 9000),
      freshnessFallback: "refuse",
   },
   own: entry("own", 0),
   host: entry("host"),
   moved: entry("moved", 60),
   moved_other: { ...entry("moved_other", 60), connectionName: "other" },
} as unknown as Record<string, ManifestEntry>;

const MOVED = new Map([
   ["moved", "its column x changed type"],
   ["moved_other", "its column x changed type"],
]);

/**
 * Each row: the address, what serving's store resolves it to at the query's
 * pin, and what the build's pin resolves it to (undefined: the run holds no
 * entry, so the build renders the upstream from its definition).
 */
const ROWS: [string, unknown, unknown][] = [
   ["fresh", { state: "bind", freshness: "fresh" }, { state: "bind" }],
   ["stale", { state: "bind", freshness: "stale" }, { state: "bind" }],
   // An extract: serving resolves it through its own catalog read
   // (extract_resolution.ts), never as a stored table; a warehouse build
   // does not read a destination's table.
   [
      "ex",
      { state: "live" },
      {
         state: "refused",
         code: "upstream-in-destination",
         destination: "lake",
      },
   ],
   // Refused: serving's refusing table never built; a build's entry on
   // another connection.
   ["unbuilt", { state: "refused", code: "load-table-unbuilt" }, undefined],
   [
      "other",
      { state: "live" },
      { state: "refused", code: "upstream-other-connection" },
   ],
   // Withdrawn by serving's bind: refused there; a build carrying its entry
   // reads it.
   [
      "withdrawn",
      { state: "refused", code: "load-table-withdrawn" },
      { state: "bind" },
   ],
   // Live: nothing bound, no refusing mark.
   ["nowhere", { state: "live" }, undefined],
   // Carried past its own bound: serving answers live, or refuses under a
   // `refuse` fallback (planned, or stamped on its binding); the build reads
   // it, its reader's window having been applied when the run was planned.
   ["carried", { state: "live" }, { state: "bind" }],
   [
      "carried_refuse",
      { state: "refused", code: "load-table-expired" },
      { state: "bind" },
   ],
   ["stamped", { state: "refused", code: "load-table-expired" }, undefined],
   // Built earlier in this run: serving's snapshot does not hold it until
   // the run commits and binds; the chained build reads it.
   ["own", { state: "live" }, { state: "bind" }],
   // A host's reference with no `dataAsOf`: past every bound for serving,
   // read by the build the host instructed.
   ["host", { state: "live" }, { state: "bind" }],
   // Moved since its build: the build's drift check refuses it.
   ["moved", { state: "live" }, { state: "refused", code: "upstream-moved" }],
   // Moved, and on another connection: the pin's connection refusal comes
   // before the drift check.
   [
      "moved_other",
      { state: "live" },
      { state: "refused", code: "upstream-other-connection" },
   ],
   // A refusing table built once, with no binding or entry now: withdrawn,
   // not unbuilt, even with no withdrawn mark.
   [
      "built_gone",
      { state: "refused", code: "load-table-withdrawn" },
      undefined,
   ],
];

describe("serving and build resolution, by upstream kind", () => {
   const store = pin(SERVING, NOW).store;
   const build = pinBuild(RUN, FACTS, MOVED);

   for (const [address, serving, built] of ROWS) {
      it(`${address}: serving and build`, () => {
         expect(store.resolve(address)).toEqual(serving as never);
         expect(build.resolve(address)).toEqual(built as never);
      });
   }

   it("keys the build's map as the store keys its handles, in the run's order", () => {
      expect([...build.upstreams.keys()]).toEqual([
         "stored:fresh",
         "stored:stale",
         "ex",
         "stored:other",
         "stored:withdrawn",
         "stored:carried",
         "stored:carried_refuse",
         "stored:own",
         "stored:host",
         "stored:moved",
         "stored:moved_other",
      ]);
      expect([...build.bound.keys()]).toEqual([
         "fresh",
         "stale",
         "withdrawn",
         "carried",
         "carried_refuse",
         "own",
         "host",
      ]);
   });

   it("names what read admission refuses at the query's pin, in order", () => {
      expect(store.refused.map((r) => [r.address, r.code])).toEqual([
         ["unbuilt", "load-table-unbuilt"],
         ["carried_refuse", "load-table-expired"],
         ["withdrawn", "load-table-withdrawn"],
         ["built_gone", "load-table-withdrawn"],
         ["stamped", "load-table-expired"],
      ]);
      expect([...store.stale]).toEqual(["stale"]);
   });

   it("resolves serving at the query's pin: the same snapshot an hour earlier serves what has since aged", () => {
      const earlier = pin(SERVING, new Date(NOW.getTime() - 3600_000)).store;
      expect(earlier.resolve("stale")).toEqual({
         state: "bind",
         freshness: "fresh",
      });
      expect(earlier.resolve("carried")).toEqual({
         state: "bind",
         freshness: "stale",
      });
      expect(earlier.resolve("stamped")).toEqual({
         state: "bind",
         freshness: "stale",
      });
   });
});
