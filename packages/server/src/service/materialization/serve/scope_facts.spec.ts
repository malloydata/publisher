// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a bind commit records of each named source's gates and row scope
 * (`scope_facts.ts`) answers as the walk it replaces, for the snapshot it
 * was recorded over and no other.
 */

import { ModelFacts } from "../../model/version_facts";
import { describe, expect, it } from "bun:test";
import type { ModelDef } from "@malloydata/malloy";
import { setEventLoopYieldBudgetMsForTesting } from "../../core/event_loop_yield";
import { makeSnapshot } from "../domain/binding";
import { gateReadsOfSource } from "../reads/gate_reads";
import {
   carriesAGate,
   recordedReads,
   recordScopeFacts,
   scopeFactsOf,
   takeScopeFactWalksForTesting,
} from "./scope_facts";
import type { GateReads } from "../reads/gate_reads_types";

/**
 * A value with every Set and Map turned into a sorted array, before any
 * `toJSON` runs: a runtime whose Set has a `toJSON` hands a replacer the
 * array in insertion order, which would make two equal sets differ.
 */
function canonical(v: unknown): unknown {
   if (v instanceof Set) {
      return [...v].map(canonical).sort((a, b) => cmp(a, b));
   }
   if (v instanceof Map) {
      return [...v].map(canonical).sort((a, b) => cmp(a, b));
   }
   if (Array.isArray(v)) return v.map(canonical);
   if (v !== null && typeof v === "object") {
      return Object.fromEntries(
         Object.entries(v).map(([k, x]) => [k, canonical(x)]),
      );
   }
   return v;
}

function cmp(a: unknown, b: unknown): number {
   const x = JSON.stringify(a) ?? "";
   const y = JSON.stringify(b) ?? "";
   return x < y ? -1 : x > y ? 1 : 0;
}

/**
 * A rendering of gate reads for comparing two of them: every field, sets
 * as sets. Undefined reads render as undefined.
 */
function showReads(r: GateReads | undefined): string | undefined {
   if (r === undefined) return undefined;
   return JSON.stringify(canonical(r));
}

/** A table source with a string and a number column. */
function table(name: string) {
   return {
      type: "table",
      name,
      tablePath: name,
      connection: "duckdb",
      dialect: "duckdb",
      sourceID: `${name}@m`,
      fields: [
         { type: "string", name: "region" },
         { type: "number", name: "amount" },
      ],
   };
}

/** `where: region = 'us'`. */
const REGION_US = {
   e: {
      node: "=",
      kids: {
         left: { node: "field", path: ["region"] },
         right: { node: "stringLiteral", literal: "us" },
      },
   },
};

const STORED = "stored@m";

/**
 * A query-shaped source `stored` over `accounts` (scoped), and a scoped
 * `hub` joining `joins` tables, which a lane re-roots with `stored`: the
 * hub's walk asks the re-rooted set about each join. Bound one table per
 * set, plus `stored` alone.
 */
function hubModel(joins: number, extraHub: Record<string, unknown> = {}) {
   const accounts = table("accounts");
   const others = Array.from({ length: joins }, (_, i) => table(`other_${i}`));
   const stored = {
      type: "query_result",
      name: "stored",
      sourceID: STORED,
      query: {
         structRef: accounts,
         pipeline: [
            {
               type: "project",
               filterList: [REGION_US],
               queryFields: [{ type: "fieldref", path: ["amount"] }],
            },
         ],
      },
      fields: [{ type: "number", name: "amount" }],
   };
   const hub = {
      ...table("hub"),
      filterList: [REGION_US],
      fields: [
         { type: "string", name: "region" },
         ...others.map((o) => ({ ...o, join: "one" })),
      ],
      ...extraHub,
   };
   const model = {
      contents: Object.fromEntries([
         ["accounts", accounts],
         ["stored", stored],
         ["hub", hub],
         ...others.map((o) => [o.name, o]),
      ]),
      exports: ["accounts", "stored", "hub", ...others.map((o) => o.name)],
   } as unknown as ModelDef;
   const sets = [[STORED], ...others.map((o) => [o.sourceID])];
   const snapshot = makeSnapshot(
      sets.map(
         (sourceIDs, i) => ({ sourceIDs, virtualHandle: `h${i}` }) as never,
      ),
   );
   const lane = {
      stored: new Set([STORED]),
      rerooted: new Set([STORED, ...others.map((o) => o.sourceID)]),
   };
   // Every pair the recording covers: none, each bound set alone and under
   // the lane's re-rooted sources, and the lane's own.
   const recordedPairs: [ReadonlySet<string>, ReadonlySet<string>][] = [
      [new Set(), new Set()],
      ...sets.flatMap((s): [ReadonlySet<string>, ReadonlySet<string>][] => [
         [new Set(s), new Set()],
         [new Set(s), lane.rerooted],
      ]),
      [lane.stored, lane.rerooted],
   ];
   return { model, others, snapshot, lane, recordedPairs };
}

/** Every subset of `ids` of at most `size` members. */
function subsetsUpTo(ids: readonly string[], size: number): string[][] {
   const out: string[][] = [[]];
   const grow = (from: number, at: string[]) => {
      if (at.length === size) return;
      for (let i = from; i < ids.length; i++) {
         const next = [...at, ids[i]];
         out.push(next);
         grow(i + 1, next);
      }
   };
   grow(0, []);
   return out;
}

const ORDERS = "orders@file:///pkg/m.malloy";

const modelDef = {
   contents: {
      orders: {
         type: "table",
         name: "orders",
         tablePath: "orders",
         connection: "duckdb",
         dialect: "duckdb",
         sourceID: ORDERS,
         fields: [{ type: "string", name: "region" }],
      },
   },
   exports: ["orders"],
} as unknown as ModelDef;

describe("recorded scope facts", () => {
   it("answer each named source as the walk does, for the snapshot recorded", async () => {
      const kept = new ModelFacts();
      const snapshot = makeSnapshot([
         { sourceIDs: [ORDERS], virtualHandle: "h" } as never,
      ]);
      await recordScopeFacts(kept, { modelDef, snapshot });
      const facts = scopeFactsOf(kept, snapshot);
      expect(facts).toBeDefined();
      for (const stored of [new Set<string>(), new Set([ORDERS])]) {
         const walked = gateReadsOfSource(
            modelDef.contents.orders,
            modelDef,
            stored,
         );
         const looked = recordedReads(facts!, "orders", stored, new Set());
         expect(looked).not.toBe("unrecorded");
         expect(showReads(looked as never)).toBe(showReads(walked));
      }
      expect(facts!.flags.get("orders")).toEqual({
         carriesGate: false,
         compositeRowFilter: false,
      });
      // Another snapshot (a later bind) reads nothing recorded for this one.
      expect(scopeFactsOf(kept, makeSnapshot([]))).toBeUndefined();
      expect(recordedReads(facts!, "elsewhere", new Set(), new Set())).toBe(
         "unrecorded",
      );
   });

   it("reads a gate anywhere beneath a source, failing closed past its depth", () => {
      expect(carriesAGate({ fields: [{ notes: ["#(doc) x"] }] })).toBe(false);
      let deep: Record<string, unknown> = {};
      const root = deep;
      for (let i = 0; i < 300; i++) {
         const next = {};
         deep.next = next;
         deep = next;
      }
      expect(carriesAGate(root)).toBe(true);
   });

   it("answer as the walk does over every bound set, those the walk never asks about included", async () => {
      // A query-shaped source whose scope reads its upstream table, beside
      // tables nothing scopes: the bindings name sets its walk asks about and
      // sets it does not, and the lane re-roots it.
      const ACCOUNTS = "accounts@m";
      const STORED = "stored@m";
      const table = (name: string, sourceID: string) => ({
         type: "table",
         name,
         tablePath: name,
         connection: "duckdb",
         dialect: "duckdb",
         sourceID,
         fields: [
            { type: "string", name: "region" },
            { type: "number", name: "amount" },
         ],
      });
      const accounts = table("accounts", ACCOUNTS);
      const others = Array.from({ length: 6 }, (_, i) =>
         table(`other_${i}`, `other_${i}@m`),
      );
      const stored = {
         type: "query_result",
         name: "stored",
         sourceID: STORED,
         query: {
            structRef: accounts,
            pipeline: [
               {
                  type: "project",
                  filterList: [
                     {
                        e: {
                           node: "=",
                           kids: {
                              left: { node: "field", path: ["region"] },
                              right: { node: "stringLiteral", literal: "us" },
                           },
                        },
                     },
                  ],
                  queryFields: [{ type: "fieldref", path: ["amount"] }],
               },
            ],
         },
         fields: [{ type: "number", name: "amount" }],
      };
      const model = {
         contents: Object.fromEntries([
            ["accounts", accounts],
            ["stored", stored],
            ...others.map((o) => [o.name, o]),
         ]),
         exports: ["accounts", "stored", ...others.map((o) => o.name)],
      } as unknown as ModelDef;
      const sets = [
         [STORED],
         [ACCOUNTS],
         [STORED, ACCOUNTS],
         ...others.map((o) => [o.sourceID]),
      ];
      const snapshot = makeSnapshot(
         sets.map(
            (sourceIDs, i) => ({ sourceIDs, virtualHandle: `h${i}` }) as never,
         ),
      );
      const lane = { stored: new Set([STORED]), rerooted: new Set([STORED]) };
      const kept = new ModelFacts();
      await recordScopeFacts(kept, { modelDef: model, snapshot, lane });
      const facts = scopeFactsOf(kept, snapshot)!;
      expect(facts).toBeDefined();
      const cases: [ReadonlySet<string>, ReadonlySet<string>][] = [
         ...sets.flatMap((s): [ReadonlySet<string>, ReadonlySet<string>][] => [
            [new Set(s), new Set()],
            [new Set(s), lane.rerooted],
         ]),
         [lane.stored, lane.rerooted],
      ];
      for (const name of ["stored", "accounts", ...others.map((o) => o.name)]) {
         const struct = model.contents[name];
         for (const [set, rerooted] of cases) {
            const looked = recordedReads(facts, name, set, rerooted);
            expect(looked).not.toBe("unrecorded");
            expect(showReads(looked as never)).toBe(
               showReads(gateReadsOfSource(struct, model, set, rerooted)),
            );
         }
      }
   });

   it("hands the event loop a turn while it records", async () => {
      const previous = setEventLoopYieldBudgetMsForTesting(0);
      try {
         let done = false;
         let ranWhileRecording = false;
         setImmediate(() => {
            ranWhileRecording = !done;
         });
         const recording = Promise.resolve(
            recordScopeFacts(new ModelFacts(), {
               modelDef,
               snapshot: makeSnapshot([
                  { sourceIDs: [ORDERS], virtualHandle: "h" } as never,
               ]),
            }),
         ).then(() => {
            done = true;
         });
         await recording;
         expect(ranWhileRecording).toBe(true);
      } finally {
         setEventLoopYieldBudgetMsForTesting(previous);
      }
   });

   it("keep one copy of each distinct read per source, however many bound sets repeat it", async () => {
      // Every single-table set is walked again under the lane (the hub's
      // walk asks the re-rooted set about each join), and those walks read
      // the same thing whichever table is bound.
      const { model, others, snapshot, lane, recordedPairs } = hubModel(24);
      const kept = new ModelFacts();
      takeScopeFactWalksForTesting();
      await recordScopeFacts(kept, { modelDef: model, snapshot, lane });
      const { walked } = takeScopeFactWalksForTesting();
      const facts = scopeFactsOf(kept, snapshot)!;
      for (const name of Object.keys(model.contents)) {
         const objects = new Set<unknown>();
         const shapes = new Set<string | undefined>();
         for (const [set, rerooted] of recordedPairs) {
            const looked = recordedReads(facts, name, set, rerooted);
            expect(looked).not.toBe("unrecorded");
            // Still the walk's answer, pair by pair.
            expect(showReads(looked as never)).toBe(
               showReads(
                  gateReadsOfSource(model.contents[name], model, set, rerooted),
               ),
            );
            objects.add(looked);
            shapes.add(showReads(looked as never));
         }
         // One object per distinct read: a walk taken again that reads what
         // another did is not kept a second time.
         expect(objects.size).toBe(shapes.size);
      }
      // A walk was taken again (the case this guards), and the sets holding
      // the same of what it asked took none of their own.
      expect(walked).toBeGreaterThan(0);
      expect(walked).toBeLessThan(others.length);
   });

   it("answer a pair the bind never recorded as a fresh walk does, when it holds the same of what a walk asked", async () => {
      const { model, others, snapshot, lane } = hubModel(6);
      const kept = new ModelFacts();
      await recordScopeFacts(kept, { modelDef: model, snapshot, lane });
      const facts = scopeFactsOf(kept, snapshot)!;
      // Bound sets are one table each; these pairs were never recorded. An
      // ID no source has, and a second table the hub's walk never asks the
      // stored set about, change nothing any walk asked.
      const UNKNOWN = "unknown@m";
      const neverRecorded: [ReadonlySet<string>, ReadonlySet<string>][] = [
         [new Set([UNKNOWN]), new Set()],
         [new Set([UNKNOWN]), lane.rerooted],
         [new Set([others[3].sourceID, UNKNOWN]), lane.rerooted],
         [new Set([others[1].sourceID, others[4].sourceID]), lane.rerooted],
         [new Set([STORED, UNKNOWN]), new Set([...lane.rerooted, UNKNOWN])],
      ];
      for (const [set, rerooted] of neverRecorded) {
         const looked = recordedReads(facts, "hub", set, rerooted);
         expect(looked).not.toBe("unrecorded");
         expect(showReads(looked as never)).toBe(
            showReads(
               gateReadsOfSource(model.contents.hub, model, set, rerooted),
            ),
         );
      }
      // A pair holding something else of what every walk asked is not
      // answered: the hub's walks asked the re-rooted set about each join,
      // and none was taken over a set re-rooting only some of them.
      expect(
         recordedReads(
            facts,
            "hub",
            new Set(),
            new Set([others[0].sourceID, others[2].sourceID]),
         ),
      ).toBe("unrecorded");
   });

   it("record a source whose walk cannot be read over every set, and look it up as undefined", async () => {
      // A filtered join whose fields are not a list: the hub's walk asks the
      // re-rooted set about every join and then fails on that one, reading
      // undefined, over every pair.
      const joins = 6;
      const { model, snapshot, lane, recordedPairs } = hubModel(joins);
      const hub = model.contents.hub as unknown as { fields: unknown[] };
      hub.fields.push({
         ...table("broken"),
         join: "one",
         filterList: [REGION_US],
         fields: 5,
      });
      for (const [set, rerooted] of recordedPairs) {
         expect(
            gateReadsOfSource(model.contents.hub, model, set, rerooted),
         ).toBeUndefined();
      }
      const kept = new ModelFacts();
      takeScopeFactWalksForTesting();
      await recordScopeFacts(kept, { modelDef: model, snapshot, lane });
      const { walked } = takeScopeFactWalksForTesting();
      const facts = scopeFactsOf(kept, snapshot)!;
      for (const [set, rerooted] of recordedPairs) {
         expect(recordedReads(facts, "hub", set, rerooted)).toBeUndefined();
      }
      // It was walked again over more than one set, as any source whose
      // walk asks about a bound table is.
      expect(walked).toBeGreaterThan(1);
      expect(facts.flags.get("hub")).toEqual({
         carriesGate: false,
         compositeRowFilter: false,
      });
   });

   it("answer every pair it answers as a fresh walk, and every recorded pair", async () => {
      // The recording's lookups against the walk over a wide set of pairs:
      // every subset of up to two of the model's IDs (and one it lacks),
      // under no, the lane's, one, and every re-rooted source.
      const { model, others, snapshot, lane, recordedPairs } = hubModel(6);
      const kept = new ModelFacts();
      await recordScopeFacts(kept, { modelDef: model, snapshot, lane });
      const facts = scopeFactsOf(kept, snapshot)!;
      const ids = [
         ...Object.values(model.contents).map(
            (c) => (c as { sourceID: string }).sourceID,
         ),
         "unknown@m",
      ];
      const reroots: ReadonlySet<string>[] = [
         new Set(),
         lane.rerooted,
         new Set([others[0].sourceID]),
         new Set(ids),
      ];
      const pairs: [ReadonlySet<string>, ReadonlySet<string>][] = [
         ...subsetsUpTo(ids, 2).flatMap((s) =>
            reroots.map((r): [ReadonlySet<string>, ReadonlySet<string>] => [
               new Set(s),
               r,
            ]),
         ),
         [new Set(ids), lane.rerooted],
      ];
      let answered = 0;
      for (const name of Object.keys(model.contents)) {
         const struct = model.contents[name];
         for (const [set, rerooted] of pairs) {
            const looked = recordedReads(facts, name, set, rerooted);
            if (looked === "unrecorded") continue;
            answered++;
            expect(showReads(looked)).toBe(
               showReads(gateReadsOfSource(struct, model, set, rerooted)),
            );
         }
         for (const [set, rerooted] of recordedPairs) {
            expect(recordedReads(facts, name, set, rerooted)).not.toBe(
               "unrecorded",
            );
         }
      }
      // Most of them are answered: the check is not vacuous.
      expect(answered).toBeGreaterThan(
         (Object.keys(model.contents).length * pairs.length) / 2,
      );
   });

   it("tell apart sets whose source IDs would spell the same text joined by a newline", async () => {
      // A quoted name may hold a newline, so one ID can read as two joined:
      // `x@m\ny@m` against `x@m` and `y@m`. A binding stores the two; a set
      // storing the one is another set, and its walk reads otherwise.
      const x = table("x");
      const y = table("y");
      const xy = table("x@m\ny");
      const join = (t: ReturnType<typeof table>) => ({
         ...t,
         join: "one",
         filterList: [REGION_US],
      });
      const hub = {
         ...table("hub"),
         filterList: [REGION_US],
         fields: [
            { type: "string", name: "region" },
            join(x),
            join(y),
            join(xy),
         ],
      };
      const model = {
         contents: { hub, x, y, [xy.name]: xy },
         exports: [],
      } as unknown as ModelDef;
      expect(xy.sourceID).toBe(`${x.sourceID}\n${y.sourceID}`);
      const both = new Set([x.sourceID, y.sourceID]);
      const snapshot = makeSnapshot([
         { sourceIDs: [...both], virtualHandle: "h0" } as never,
      ]);
      const kept = new ModelFacts();
      await recordScopeFacts(kept, { modelDef: model, snapshot });
      const facts = scopeFactsOf(kept, snapshot)!;
      const none = new Set<string>();
      const one = new Set([xy.sourceID]);
      const walked = gateReadsOfSource(hub, model, one, none);
      // The case this guards: the two walks read differently.
      expect(showReads(walked)).not.toBe(
         showReads(gateReadsOfSource(hub, model, both, none)),
      );
      const looked = recordedReads(facts, "hub", one, none);
      if (looked !== "unrecorded") {
         expect(showReads(looked)).toBe(showReads(walked));
      }
      // The recorded side: the two-ID set the binding stores still answers
      // as its own walk.
      const recordedBoth = recordedReads(facts, "hub", both, none);
      expect(recordedBoth).not.toBe("unrecorded");
      expect(showReads(recordedBoth as never)).toBe(
         showReads(gateReadsOfSource(hub, model, both, none)),
      );
   });
});
