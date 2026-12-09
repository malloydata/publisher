// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a recorded scope-fact lookup answers, against the gate-read walk it
 * stands for, across the shapes a bind records under: one bound set (a
 * `storage=` manifest), one set per table (a table-name manifest), the
 * served copy's lane, and pairs nothing recorded. The claim each spec
 * tests: a lookup gives exactly the walk's answer for that source and pair
 * of sets, or says `unrecorded` so read admission walks live.
 *
 * Each `it` names the behaviour it pins in brackets, so a failure names the
 * question it answers.
 */

import { describe, expect, it } from "bun:test";
import type { ModelDef } from "@malloydata/malloy";
import { makeSnapshot, type Snapshot } from "../domain/binding";
import { gateReadsOfSource } from "../reads/gate_reads";
import type { GateReads } from "../reads/gate_reads_types";
import { clearQueryWalks, queryWalks } from "./query_walks";
import { ReadAdmission } from "./read_admission";
import {
   recordedReads,
   recordScopeFacts,
   scopeFactsOf,
   type ScopeLane,
   takeScopeFactWalksForTesting,
} from "./scope_facts";

/** Sets and Maps as sorted arrays, before any `toJSON` runs. */
function canonical(v: unknown): unknown {
   if (v instanceof Set || v instanceof Map) {
      return [...v]
         .map(canonical)
         .map((x) => JSON.stringify(x) ?? "undefined")
         .sort();
   }
   if (Array.isArray(v)) return v.map(canonical);
   if (v !== null && typeof v === "object") {
      return Object.fromEntries(
         Object.entries(v).map(([k, x]) => [k, canonical(x)]),
      );
   }
   return v;
}

function show(r: GateReads | undefined | "unrecorded"): string | undefined {
   if (r === undefined || r === "unrecorded") return r;
   return JSON.stringify(canonical(r));
}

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

const REGION_US = {
   e: {
      node: "=",
      kids: {
         left: { node: "field", path: ["region"] },
         right: { node: "stringLiteral", literal: "us" },
      },
   },
};

type Pair = readonly [ReadonlySet<string>, ReadonlySet<string>];

/**
 * A scoped `hub` joining `joins` filtered tables, a query-shaped `stored`
 * over a scoped `accounts`, and the tables themselves: the hub's walk asks
 * both sets about every join.
 */
function model(joins: number) {
   const accounts = { ...table("accounts"), filterList: [REGION_US] };
   const others = Array.from({ length: joins }, (_, i) => table(`t${i}`));
   const stored = {
      type: "query_result",
      name: "stored",
      sourceID: "stored@m",
      query: {
         structRef: accounts,
         pipeline: [
            {
               type: "project",
               filterList: [REGION_US],
               queryFields: [
                  { type: "fieldref", path: ["region"] },
                  { type: "fieldref", path: ["amount"] },
               ],
            },
         ],
      },
      fields: [
         { type: "string", name: "region" },
         { type: "number", name: "amount" },
      ],
   };
   const hub = {
      ...table("hub"),
      filterList: [REGION_US],
      fields: [
         { type: "string", name: "region" },
         ...others.map((o) => ({ ...o, join: "one", filterList: [REGION_US] })),
         // A joined query-shaped source: re-rooting it changes what the
         // hub's scope reads, so a lookup under the wrong re-rooted set shows.
         { ...stored, join: "one", filterList: [REGION_US] },
      ],
   };
   const contents: Record<string, unknown> = {
      accounts,
      stored,
      hub,
      ...Object.fromEntries(others.map((o) => [o.name, o])),
   };
   return {
      modelDef: { contents, exports: [] } as unknown as ModelDef,
      ids: Object.values(contents).map(
         (c) => (c as { sourceID: string }).sourceID,
      ),
      others,
   };
}

/** The shapes a bind records under, each with the pairs it records. */
function shapes(joins: number) {
   const m = model(joins);
   const empty = new Set<string>();
   const each = m.others.map((o) => [o.sourceID]);
   const lane: ScopeLane = {
      stored: new Set(["stored@m"]),
      rerooted: new Set(["stored@m", ...m.others.map((o) => o.sourceID)]),
   };
   const snap = (sets: string[][]) =>
      makeSnapshot(
         sets.map(
            (sourceIDs, i) => ({ sourceIDs, virtualHandle: `h${i}` }) as never,
         ),
      );
   return {
      m,
      "storage-1set": {
         snapshot: snap([m.ids]),
         lane: undefined as ScopeLane | undefined,
         pairs: [
            [empty, empty],
            [new Set(m.ids), empty],
         ] as Pair[],
      },
      "tablename-nsets": {
         snapshot: snap(each),
         lane: undefined as ScopeLane | undefined,
         pairs: [
            [empty, empty],
            ...each.map((s): Pair => [new Set(s), empty]),
         ] as Pair[],
      },
      lane: {
         snapshot: snap(each),
         lane,
         pairs: [
            [empty, empty],
            ...each.flatMap((s): Pair[] => [
               [new Set(s), empty],
               [new Set(s), lane.rerooted],
            ]),
            [lane.stored, lane.rerooted],
         ] as Pair[],
      },
   };
}

const COLUMNS = ["storage-1set", "tablename-nsets", "lane"] as const;

async function record(
   modelDef: ModelDef,
   snapshot: Snapshot,
   lane: ScopeLane | undefined,
) {
   const runtime = {};
   await recordScopeFacts(runtime, {
      modelDef,
      snapshot,
      ...(lane ? { lane } : {}),
   });
   return scopeFactsOf(runtime, snapshot)!;
}

describe("scope facts behaviour", () => {
   for (const col of COLUMNS) {
      it(`[lookup-equals-walk-recorded/${col}] every recorded pair answers as the walk`, async () => {
         const s = shapes(6);
         const shape = s[col];
         const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
         for (const name of Object.keys(s.m.modelDef.contents)) {
            const struct = s.m.modelDef.contents[name];
            for (const [stored, rerooted] of shape.pairs) {
               const looked = recordedReads(facts, name, stored, rerooted);
               expect(looked).not.toBe("unrecorded");
               expect(show(looked)).toBe(
                  show(
                     gateReadsOfSource(struct, s.m.modelDef, stored, rerooted),
                  ),
               );
            }
         }
      });
   }

   it("[lookup-unrecorded-pair/unrecorded-path] a pair nothing recorded is unrecorded or the walk, never another answer", async () => {
      const s = shapes(4);
      const shape = s.lane;
      const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
      const ids = [...s.m.ids, "unknown@m"];
      const subsets: string[][] = [[]];
      for (let i = 0; i < ids.length; i++) {
         subsets.push([ids[i]]);
         for (let j = i + 1; j < ids.length; j++)
            subsets.push([ids[i], ids[j]]);
      }
      const reroots = [new Set<string>(), shape.lane!.rerooted, new Set(ids)];
      let answered = 0;
      let total = 0;
      for (const name of Object.keys(s.m.modelDef.contents)) {
         const struct = s.m.modelDef.contents[name];
         for (const sub of subsets) {
            for (const rerooted of reroots) {
               const stored = new Set(sub);
               const looked = recordedReads(facts, name, stored, rerooted);
               total++;
               if (looked === "unrecorded") continue;
               answered++;
               expect(show(looked)).toBe(
                  show(
                     gateReadsOfSource(struct, s.m.modelDef, stored, rerooted),
                  ),
               );
            }
         }
      }
      expect(answered).toBeGreaterThan(0);
      expect(total).toBeGreaterThan(answered);
   });

   for (const col of COLUMNS) {
      it(`[reads-nothing-source/${col}] a source whose reads nothing can change answers every pair as the walk`, async () => {
         const s = shapes(3);
         const shape = s[col];
         const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
         const plain = s.m.others[0];
         for (const stored of [
            new Set<string>(),
            new Set([plain.sourceID]),
            new Set(["unknown@m"]),
         ]) {
            const looked = recordedReads(facts, plain.name, stored, new Set());
            expect(show(looked)).toBe(
               show(gateReadsOfSource(plain, s.m.modelDef, stored, new Set())),
            );
         }
      });
   }

   for (const col of COLUMNS) {
      it(`[unreadable-walk/${col}] a source whose walk cannot be read looks up as undefined, as the walk reads`, async () => {
         const s = shapes(3);
         const hub = s.m.modelDef.contents.hub as unknown as {
            fields: unknown[];
         };
         hub.fields.push({
            ...table("broken"),
            join: "one",
            filterList: [REGION_US],
            fields: 5,
         });
         const shape = s[col];
         const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
         for (const [stored, rerooted] of shape.pairs) {
            expect(
               gateReadsOfSource(hub, s.m.modelDef, stored, rerooted),
            ).toBeUndefined();
            expect(
               recordedReads(facts, "hub", stored, rerooted),
            ).toBeUndefined();
         }
      });
   }

   it("[gate-flags/tablename-nsets] a gated source is flagged, an ungated one is not", async () => {
      const s = shapes(2);
      const gated = {
         ...table("gated"),
         blockNotes: [{ text: "#(authorize) $USER_ROLE = 'admin'" }],
      };
      (s.m.modelDef.contents as Record<string, unknown>).gated = gated;
      const shape = s["tablename-nsets"];
      const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
      expect(facts.flags.get("gated")?.carriesGate).toBe(true);
      expect(facts.flags.get("t0")?.carriesGate).toBe(false);
   });

   it("[set-order-independence/tablename-nsets] the same IDs in another insertion order look up the same object", async () => {
      const s = shapes(4);
      const shape = s.lane;
      const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
      const fwd = [...shape.lane!.rerooted];
      const rev = [...fwd].reverse();
      for (const stored of [
         ["stored@m"],
         [s.m.others[1].sourceID],
         ["stored@m", s.m.others[2].sourceID],
      ]) {
         const a = recordedReads(facts, "hub", new Set(stored), new Set(fwd));
         const b = recordedReads(
            facts,
            "hub",
            new Set([...stored].reverse()),
            new Set(rev),
         );
         expect(a).toBe(b);
      }
   });

   for (const col of COLUMNS) {
      it(`[nondeterministic-walk/${col}] a source whose walk reads state outside the model is never answered from the recording`, async () => {
         // A join whose source ID is drawn from a seeded sequence on every
         // read: the walk is not a function of the model and its answers,
         // so no recorded walk can stand for a live one.
         const s = shapes(3);
         let seed = 7;
         const flip = {
            ...table("flip"),
            join: "one",
            filterList: [REGION_US],
         } as Record<string, unknown>;
         const [a, b] = s.m.others;
         Object.defineProperty(flip, "sourceID", {
            get: () => {
               seed = (seed * 1103515245 + 12345) % 2147483648;
               return (seed >> 16) & 1 ? a.sourceID : b.sourceID;
            },
            enumerable: true,
         });
         const hub = {
            ...table("hub"),
            filterList: [REGION_US],
            fields: [{ type: "string", name: "region" }, flip],
         };
         (s.m.modelDef.contents as Record<string, unknown>).hub = hub;
         const shape = s[col];
         takeScopeFactWalksForTesting();
         const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
         const { undecided } = takeScopeFactWalksForTesting();
         // The case this guards: two live walks over one pair disagree.
         const one = new Set([a.sourceID]);
         const live = new Set(
            Array.from({ length: 4 }, () =>
               show(gateReadsOfSource(hub, s.m.modelDef, one, new Set())),
            ),
         );
         expect(live.size).toBeGreaterThan(1);
         if (col === "storage-1set") {
            // A known gap: over one bound set the source is walked once
            // per path, so its walks never meet on a question to
            // disagree, and the recording still answers it. A guard that
            // catches it fails these two lines: update them with it.
            expect(undecided).toBe(0);
            expect(recordedReads(facts, "hub", new Set(), new Set())).not.toBe(
               "unrecorded",
            );
         } else {
            // The recording dropped that one source.
            expect(undecided).toBe(1);
            for (const [stored, rerooted] of shape.pairs) {
               expect(recordedReads(facts, "hub", stored, rerooted)).toBe(
                  "unrecorded",
               );
            }
         }
         // Other sources are unaffected.
         expect(recordedReads(facts, "stored", new Set(), new Set())).not.toBe(
            "unrecorded",
         );
      });
   }

   it("[lookup-steps/lane] a lookup asks the query's sets only the questions on one walk's path", async () => {
      const s = shapes(12);
      const shape = s.lane;
      const facts = await record(s.m.modelDef, shape.snapshot, shape.lane);
      /** A set that keeps every ID it is asked about, in order. */
      const counted = (of: ReadonlySet<string>) => {
         const asked: string[] = [];
         const set = {
            has: (id: string) => {
               asked.push(id);
               return of.has(id);
            },
         } as unknown as ReadonlySet<string>;
         return { asked, set };
      };
      for (const [stored, rerooted] of shape.pairs) {
         const a = counted(stored);
         const b = counted(rerooted);
         expect(recordedReads(facts, "hub", a.set, b.set)).not.toBe(
            "unrecorded",
         );
         const w1 = counted(stored);
         const w2 = counted(rerooted);
         gateReadsOfSource(
            s.m.modelDef.contents.hub,
            s.m.modelDef,
            w1.set,
            w2.set,
         );
         // Each distinct question the walk asks, once: no more for a lookup.
         expect(a.asked.length + b.asked.length).toBe(
            new Set(w1.asked).size + new Set(w2.asked).size,
         );
      }
   });

   it("[recording-throws/tablename-nsets] a source whose IR throws when read is left unrecorded; the rest record", async () => {
      const s = shapes(2);
      const bad = { ...table("bad") } as Record<string, unknown>;
      Object.defineProperty(bad, "blockNotes", {
         get: () => {
            throw new Error("unreadable IR");
         },
         enumerable: true,
      });
      (s.m.modelDef.contents as Record<string, unknown>).bad = bad;
      // A source after it, which a recording that stopped at `bad` would miss.
      (s.m.modelDef.contents as Record<string, unknown>).after = table("after");
      const shape = s["tablename-nsets"];
      const runtime = {};
      const out = await recordScopeFacts(runtime, {
         modelDef: s.m.modelDef,
         snapshot: shape.snapshot,
      });
      // The source and its error's code, never the message.
      expect(out.failed).toHaveLength(1);
      expect(out.failed[0].source).toBe("bad");
      expect(typeof out.failed[0].code).toBe("string");
      expect(out.failed[0].code).not.toContain("unreadable IR");
      const facts = scopeFactsOf(runtime, shape.snapshot)!;
      expect(recordedReads(facts, "bad", new Set(), new Set())).toBe(
         "unrecorded",
      );
      expect(facts.flags.has("bad")).toBe(false);
      expect(recordedReads(facts, "hub", new Set(), new Set())).not.toBe(
         "unrecorded",
      );
      expect(facts.flags.has("after")).toBe(true);
      expect(recordedReads(facts, "after", new Set(), new Set())).not.toBe(
         "unrecorded",
      );
   });

   it("[recording-throws/tablename-nsets] an error whose own accessors throw still leaves only its source unrecorded", async () => {
      const s = shapes(2);
      const bad = { ...table("bad") } as Record<string, unknown>;
      Object.defineProperty(bad, "blockNotes", {
         get: () => {
            const err = new Error("unreadable IR");
            for (const key of ["code", "reason", "name"]) {
               Object.defineProperty(err, key, {
                  get: () => {
                     throw new Error("an accessor that throws");
                  },
               });
            }
            throw err;
         },
         enumerable: true,
      });
      (s.m.modelDef.contents as Record<string, unknown>).bad = bad;
      // A source after it, which a recording that stopped at `bad` would miss.
      (s.m.modelDef.contents as Record<string, unknown>).after = table("after");
      const shape = s["tablename-nsets"];
      const runtime = {};
      const out = await recordScopeFacts(runtime, {
         modelDef: s.m.modelDef,
         snapshot: shape.snapshot,
      });
      expect(out.failed).toEqual([{ source: "bad", code: "Error" }]);
      const facts = scopeFactsOf(runtime, shape.snapshot)!;
      expect(recordedReads(facts, "hub", new Set(), new Set())).not.toBe(
         "unrecorded",
      );
      expect(facts.flags.has("after")).toBe(true);
      expect(recordedReads(facts, "after", new Set(), new Set())).not.toBe(
         "unrecorded",
      );
   });

   it("[guard-dropped-source/tablename-nsets] the recording names the sources it dropped", async () => {
      const s = shapes(3);
      let seed = 11;
      const flip = {
         ...table("flip"),
         join: "one",
         filterList: [REGION_US],
      } as Record<string, unknown>;
      const [a, b] = s.m.others;
      Object.defineProperty(flip, "sourceID", {
         get: () => {
            seed = (seed * 1103515245 + 12345) % 2147483648;
            return (seed >> 16) & 1 ? a.sourceID : b.sourceID;
         },
         enumerable: true,
      });
      (s.m.modelDef.contents as Record<string, unknown>).hub = {
         ...table("hub"),
         filterList: [REGION_US],
         fields: [{ type: "string", name: "region" }, flip],
      };
      const out = await recordScopeFacts(
         {},
         {
            modelDef: s.m.modelDef,
            snapshot: s["tablename-nsets"].snapshot,
         },
      );
      expect(out.undecided).toEqual(["hub"]);
      expect(out.failed).toEqual([]);
   });

   it("[record-cost-worst-case/tablename-nsets] a bound set holding nothing a source asked about costs no descent of its tree", async () => {
      // A scoped hub over many joins, bound beside many tables it never
      // joins: every pair ends at the first walk's leaf, and recording it
      // asks each pair's set a few membership questions, not the hub's
      // whole path once per pair.
      const joins = 200;
      const s = shapes(joins);
      const unrelated = Array.from({ length: joins }, (_, i) => table(`u${i}`));
      for (const u of unrelated) {
         (s.m.modelDef.contents as Record<string, unknown>)[u.name] = u;
      }
      const snapshot = makeSnapshot(
         unrelated.map(
            (u, i) =>
               ({ sourceIDs: [u.sourceID], virtualHandle: `u${i}` }) as never,
         ),
      );
      const hub = s.m.modelDef.contents.hub;
      const pathLength = (() => {
         let n = 0;
         const counting = {
            has: () => {
               n++;
               return false;
            },
         } as unknown as ReadonlySet<string>;
         gateReadsOfSource(hub, s.m.modelDef, counting, counting);
         return n;
      })();
      expect(pathLength).toBeGreaterThan(joins);
      const has = Set.prototype.has;
      let calls = 0;
      Set.prototype.has = function (this: Set<unknown>, v: unknown) {
         calls++;
         return has.call(this, v);
      };
      let facts;
      try {
         const runtime = {};
         takeScopeFactWalksForTesting();
         await recordScopeFacts(runtime, { modelDef: s.m.modelDef, snapshot });
         facts = scopeFactsOf(runtime, snapshot)!;
      } finally {
         Set.prototype.has = has;
      }
      expect(takeScopeFactWalksForTesting().walked).toBe(0);
      // Far fewer than one descent of the hub's path per pair.
      expect(calls).toBeLessThan((joins * pathLength) / 4);
      const looked = recordedReads(
         facts,
         "hub",
         new Set([unrelated[7].sourceID]),
         new Set(),
      );
      expect(show(looked)).toBe(
         show(
            gateReadsOfSource(
               hub,
               s.m.modelDef,
               new Set([unrelated[7].sourceID]),
               new Set(),
            ),
         ),
      );
   });

   it("[query-pinned-other-snapshot/unrecorded-path] another snapshot reads nothing recorded; one rebuilt over the same tables reads all", async () => {
      const s = shapes(2);
      const shape = s["tablename-nsets"];
      const runtime = {};
      await recordScopeFacts(runtime, {
         modelDef: s.m.modelDef,
         snapshot: shape.snapshot,
      });
      expect(scopeFactsOf(runtime, makeSnapshot([]))).toBeUndefined();
      const rebuilt = makeSnapshot(
         shape.snapshot.bindings.map((b) => ({ ...(b as object) }) as never),
      );
      expect(scopeFactsOf(runtime, rebuilt)).toBeDefined();
   });

   // Two recordings on one runtime at once would leave whichever finishes
   // last: production never starts one, since every writer of the facts (a
   // commit, a lapse, a publish) runs behind the binding's commit chain
   // (package_materialization_lifecycle.spec.ts pins that order).

   for (const col of COLUMNS) {
      it(`[scope-fallback-walks/${col}] admission answers every recorded pair as the walk over its own sets, walking no scope`, async () => {
         const s = shapes(4);
         const shape = s[col];
         const runtime = {};
         await recordScopeFacts(runtime, {
            modelDef: s.m.modelDef,
            snapshot: shape.snapshot,
            ...(shape.lane ? { lane: shape.lane } : {}),
         });
         clearQueryWalks();
         for (const [stored, rerooted] of shape.pairs) {
            const admission = new ReadAdmission(
               {
                  queryString: "run: hub -> v",
                  givens: undefined,
                  authorRunnable: {
                     runtime,
                     getPreparedQuery: async () => ({
                        _query: { structRef: "hub" },
                        _modelDef: s.m.modelDef,
                     }),
                  } as never,
               },
               shape.snapshot,
            );
            const gateReadsFor = (
               admission as unknown as {
                  gateReadsFor: (
                     tables: readonly unknown[],
                     onTables: ReadonlySet<string>,
                  ) => Promise<unknown>;
               }
            ).gateReadsFor.bind(admission);
            const read = await gateReadsFor(
               stored.size ? [{ tier: "storage", sourceIDs: [...stored] }] : [],
               rerooted,
            );
            // Looked up under the answer's own stored and re-rooted sets:
            // the hub joins a query-shaped source the lane re-roots, so a
            // lookup under another re-rooted set reads otherwise.
            expect(show(read as GateReads | undefined)).toBe(
               show(
                  gateReadsOfSource(
                     s.m.modelDef.contents.hub,
                     s.m.modelDef,
                     stored,
                     rerooted,
                  ),
               ),
            );
         }
         expect(queryWalks().get("scope") ?? 0).toBe(0);
      });
   }
});
