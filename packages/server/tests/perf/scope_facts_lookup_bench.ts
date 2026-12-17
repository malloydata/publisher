// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one recorded scope-facts lookup (`recordedReads`) costs, against the
 * gate-read walk it replaces. A lookup asks the query's sets the questions
 * on one path of the source's tree of walks, so its cost grows with the
 * questions a walk asks, not with the walks kept; this times it on a synthetic
 * model: a scoped `hub` joining JOINS tables, a query-shaped source over a
 * scoped table, and JOINS + 1 single-table bound sets, re-rooted by a lane
 * (the shape a table-name manifest binds). Prints timings only; nothing
 * here asserts a time.
 *
 *   bun tests/perf/scope_facts_lookup_bench.ts [joins] [rounds]
 */

import type { ModelDef } from "@malloydata/malloy";
import { makeSnapshot } from "../../src/service/materialization/domain/binding";
import { gateReadsOfSource } from "../../src/service/materialization/reads/gate_reads";
import {
   recordedReads,
   recordScopeFacts,
   scopeFactsOf,
   takeScopeFactWalksForTesting,
} from "../../src/service/materialization/serve/scope_facts";
import { testSourceID } from "../../src/test_helpers/test_file_url";

/** A command-line count: a safe integer of at least `min`, else exit. */
function count(arg: string | undefined, fallback: number, min: number): number {
   const n = arg === undefined ? fallback : Number(arg);
   if (!Number.isSafeInteger(n) || n < min) {
      console.error(`expected a whole number of at least ${min}, got ${arg}`);
      process.exit(2);
   }
   return n;
}

const JOINS = count(process.argv[2], 28, 0);
const ROUNDS = count(process.argv[3], 2_000, 1);

const REGION_US = {
   e: {
      node: "=",
      kids: {
         left: { node: "field", path: ["region"] },
         right: { node: "stringLiteral", literal: "us" },
      },
   },
};

function table(name: string) {
   return {
      type: "table",
      name,
      tablePath: name,
      connection: "duckdb",
      dialect: "duckdb",
      // Source IDs as long as a compiled model's (name@file URL).
      sourceID: testSourceID(
         name,
         "packages",
         "bench",
         "models",
         `${name}.malloy`,
      ),
      fields: [
         { type: "string", name: "region" },
         { type: "number", name: "amount" },
      ],
   };
}

const accounts = { ...table("accounts"), filterList: [REGION_US] };
const others = Array.from({ length: JOINS }, (_, i) => table(`other_${i}`));
const STORED = testSourceID(
   "stored",
   "packages",
   "bench",
   "models",
   "stored.malloy",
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
      // Each join filtered on its own string column: the walk asks the stored
      // set about every joined table, so every single-table set is walked
      // again and the source keeps a walk per bound set (a lookup's worst case).
      ...others.map((o) => ({ ...o, join: "one", filterList: [REGION_US] })),
   ],
};
const model = {
   contents: Object.fromEntries([
      ["accounts", accounts],
      ["stored", stored],
      ["hub", hub],
      ...others.map((o) => [o.name, o]),
   ]),
   exports: [],
} as unknown as ModelDef;
const sets = [[STORED], ...others.map((o) => [o.sourceID])];
const snapshot = makeSnapshot(
   sets.map((sourceIDs, i) => ({ sourceIDs, virtualHandle: `h${i}` }) as never),
);
const lane = {
   stored: new Set([STORED]),
   rerooted: new Set([STORED, ...others.map((o) => o.sourceID)]),
};
const pairs: [ReadonlySet<string>, ReadonlySet<string>][] = [
   [new Set(), new Set()],
   ...sets.flatMap((s): [ReadonlySet<string>, ReadonlySet<string>][] => [
      [new Set(s), new Set()],
      [new Set(s), lane.rerooted],
   ]),
   [lane.stored, lane.rerooted],
];

const runtime = {};
takeScopeFactWalksForTesting();
const t = performance.now();
await recordScopeFacts(runtime, { modelDef: model, snapshot, lane });
const recordMs = performance.now() - t;
const { walked, reused } = takeScopeFactWalksForTesting();
const facts = scopeFactsOf(runtime, snapshot)!;

const names = ["hub", "stored", "accounts"];
let sink = 0;
/** Lookups answered from the recording, and those that read unrecorded. */
const lookups = { hits: 0, misses: 0 };
/** Microseconds per call of `fn` over every pair, for source `name`. */
function perCall(
   name: string,
   rounds: number,
   fn: (
      name: string,
      s: ReadonlySet<string>,
      r: ReadonlySet<string>,
   ) => unknown,
): number {
   const start = performance.now();
   for (let i = 0; i < rounds; i++) {
      for (const [s, r] of pairs) if (fn(name, s, r) !== "unrecorded") sink++;
   }
   return Number(
      (((performance.now() - start) * 1000) / (rounds * pairs.length)).toFixed(
         2,
      ),
   );
}
const bySource = Object.fromEntries(
   names.map((name) => [
      name,
      {
         lookupUs: perCall(name, ROUNDS, (n, s, r) => {
            const found = recordedReads(facts, n, s, r);
            if (found === "unrecorded") lookups.misses++;
            else lookups.hits++;
            return found;
         }),
         walkUs: perCall(
            name,
            Math.max(1, Math.floor(ROUNDS / 100)),
            (n, s, r) => gateReadsOfSource(model.contents[n], model, s, r),
         ),
      },
   ]),
);

console.log(
   JSON.stringify(
      {
         joins: JOINS,
         boundSets: sets.length,
         pairs: pairs.length,
         recordMs: Number(recordMs.toFixed(1)),
         // Walks over a bound pair: not each source's first walk, nor its replay (both in recordMs).
         boundPairWalksTaken: walked,
         pairsReusingAWalk: reused,
         bySource,
         lookupHits: lookups.hits,
         lookupMisses: lookups.misses,
         walked: sink > 0,
      },
      null,
      2,
   ),
);
