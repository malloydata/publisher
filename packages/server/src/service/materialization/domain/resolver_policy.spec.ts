// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The resolver's two policies, held field by field: each path resolved by
// its own policy reads what its pin reads, and flipping one field of either
// policy changes exactly the upstream kinds that field governs, and no
// other. resolution_characterization.spec.ts pins what each path reads.

import { describe, expect, it } from "bun:test";

import {
   type Binding,
   makeSnapshot,
   pin,
   type RefusingTable,
   storedHandle,
   storeFacts,
} from "./binding";
import { buildFacts, pinBuild, type UpstreamFacts } from "./build_resolution";
import { freshnessOf } from "./freshness";
import {
   BUILD_POLICY,
   type HandleFacts,
   resolve,
   type ResolutionPolicy,
   SERVING_POLICY,
} from "./resolver";
import type { FreshnessManifest, ManifestEntry } from "./types";

const NOW = new Date("2026-07-07T12:00:00.000Z");

const asOf = (ageSeconds: number) =>
   new Date(NOW.getTime() - ageSeconds * 1000).toISOString();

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

const extract = (address: string) =>
   ({
      sourceEntityId: address,
      tableName: `lake.${address}`,
      destination: "lake",
      extract: { target: `lake.${address}`, address, generation: 1 },
   }) as unknown as ManifestEntry;

const SNAPSHOT = makeSnapshot(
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
   ]),
);

const FACTS: UpstreamFacts = {
   connectionsByAddress: Object.fromEntries(
      ["fresh", "other", "withdrawn", "carried", "own", "host", "moved"].map(
         (a) => [a, ["wh"]],
      ),
   ),
};

const RUN = {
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
} as unknown as Record<string, ManifestEntry>;

const MOVED = new Map([["moved", "its column x changed type"]]);
const BUILT_THIS_RUN = new Set(["own"]);

const ADDRESSES = [
   "fresh",
   "stale",
   "ex",
   "unbuilt",
   "other",
   "withdrawn",
   "nowhere",
   "carried",
   "carried_refuse",
   "stamped",
   "own",
   "host",
   "moved",
];

/** Serving's facts: the snapshot, aged at {@link NOW}. */
const SERVING_FACTS = storeFacts(
   SNAPSHOT,
   (b) =>
      freshnessOf(
         {
            dataAsOf: b.freshAsOf,
            freshnessWindowSeconds: b.freshnessWindowSeconds,
            freshnessMaxSeconds: b.freshnessMaxSeconds,
            freshnessFallback: b.freshnessFallback,
         },
         NOW,
      ),
   (id) =>
      SNAPSHOT.entries[id] === undefined
         ? undefined
         : freshnessOf(SNAPSHOT.entries[id], NOW),
);

/**
 * Serving's overlay never holds anything; this one holds the table a run
 * built, so a policy that reads an overlay shows it.
 */
const SERVING_OVERLAY = new Map<string, HandleFacts<never>>([
   [storedHandle("own"), { tables: [{ age: () => "fresh" }] }],
]);

const BUILD = buildFacts(RUN, FACTS, MOVED, BUILT_THIS_RUN, NOW);
const buildHandle = (address: string) =>
   BUILD.handles.get(address) ?? storedHandle(address);

function servingUnder(policy: ResolutionPolicy) {
   return new Map(
      ADDRESSES.map((a) => [
         a,
         resolve(storedHandle(a), SERVING_FACTS, SERVING_OVERLAY, policy),
      ]),
   );
}

function buildUnder(policy: ResolutionPolicy) {
   return new Map(
      ADDRESSES.map((a) => [
         a,
         resolve(buildHandle(a), BUILD.facts, BUILD.overlay, policy),
      ]),
   );
}

/** The addresses whose resolution differs between `a` and `b`. */
function changed<R>(a: Map<string, R>, b: Map<string, R>): string[] {
   return ADDRESSES.filter(
      (address) =>
         JSON.stringify(a.get(address)) !== JSON.stringify(b.get(address)),
   );
}

/** `policy` with `field` set to its other value. */
function flipped(
   policy: ResolutionPolicy,
   field: keyof ResolutionPolicy,
): ResolutionPolicy {
   const other = {
      freshness: { "own-bound": "planned", planned: "own-bound" },
      marks: { fallback: "drift-check", "drift-check": "fallback" },
      pin: { query: "build", build: "query" },
   } as const;
   return {
      ...policy,
      [field]: (other[field] as Record<string, string>)[policy[field]],
   };
}

describe("each path reads its pin through the resolver", () => {
   it("serving's store resolves every stored handle as the resolver does under serving's policy", () => {
      const store = pin(SNAPSHOT, NOW).store;
      const core = servingUnder(SERVING_POLICY);
      for (const address of ADDRESSES) {
         expect(store.resolve(address)).toEqual(core.get(address) as never);
      }
   });

   it("a build's pin resolves every upstream as the resolver does under a build's policy", () => {
      const pinned = pinBuild(RUN, FACTS, MOVED, {
         builtThisRun: BUILT_THIS_RUN,
      });
      const core = buildUnder(BUILD_POLICY);
      for (const address of ADDRESSES) {
         const r = core.get(address)!;
         expect(pinned.resolve(address)).toEqual(
            r.state === "live"
               ? undefined
               : r.state === "bind"
                 ? { state: "bind" }
                 : (r as never),
         );
      }
   });
});

describe("flipping one policy field changes exactly the cases it governs", () => {
   const SERVING_FLIPS: [keyof ResolutionPolicy, string[]][] = [
      // Not aged at the pin: what has aged past its window or bound is read.
      ["freshness", ["stale", "carried", "carried_refuse", "stamped", "host"]],
      // No mark refuses: a refusing table no table serves is answered live.
      ["marks", ["unbuilt", "withdrawn", "carried_refuse", "stamped"]],
      // A build's pin: the run's own table is read.
      ["pin", ["own"]],
   ];
   const BUILD_FLIPS: [keyof ResolutionPolicy, string[]][] = [
      // Aged by its own bound: stale is told apart, and a carried table or
      // a host reference with no dataAsOf, past it, is not read.
      ["freshness", ["stale", "carried", "carried_refuse", "host"]],
      // No drift check: a moved table is read.
      ["marks", ["moved"]],
      // A query's pin: the table this run built is not read.
      ["pin", ["own"]],
   ];

   for (const [field, expected] of SERVING_FLIPS) {
      it(`serving, ${field}`, () => {
         expect(
            changed(
               servingUnder(SERVING_POLICY),
               servingUnder(flipped(SERVING_POLICY, field)),
            ),
         ).toEqual(expected);
      });
   }

   for (const [field, expected] of BUILD_FLIPS) {
      it(`build, ${field}`, () => {
         expect(
            changed(
               buildUnder(BUILD_POLICY),
               buildUnder(flipped(BUILD_POLICY, field)),
            ),
         ).toEqual(expected);
         // The same through a build's pin, as its readers see it: a bind's
         // age is not part of a build's resolution.
         const pinned = (policy: ResolutionPolicy) => {
            const p = pinBuild(RUN, FACTS, MOVED, {
               builtThisRun: BUILT_THIS_RUN,
               policy,
               ageAt: NOW,
            });
            return new Map(ADDRESSES.map((a) => [a, p.resolve(a)]));
         };
         expect(
            changed(pinned(BUILD_POLICY), pinned(flipped(BUILD_POLICY, field))),
         ).toEqual(expected.filter((a) => a !== "stale"));
      });
   }

   it("the two policies differ in every field", () => {
      for (const field of ["freshness", "marks", "pin"] as const) {
         expect(SERVING_POLICY[field]).not.toBe(BUILD_POLICY[field]);
         expect(flipped(SERVING_POLICY, field)[field]).toBe(
            BUILD_POLICY[field],
         );
      }
   });
});
