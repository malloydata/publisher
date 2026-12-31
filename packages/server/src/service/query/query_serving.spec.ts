// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { ModelFacts } from "../model/version_facts";
import { binaryCollationRuntime } from "../../test_helpers/binary_collation_runtime";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type QueryMaterializer,
   SingleConnectionRuntime,
   type VirtualMap,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   type Binding,
   makeSnapshot,
   pin,
} from "../materialization/domain/binding";
import type { BuildManifest } from "../materialization/domain/types";
import { gateColumnTypeExact } from "../materialization/domain/gate_policy";
import type { GraftScope } from "../governance/gate_classification";
import type { RouteDecision } from "./query_router";
import { installSettings } from "../../test_helpers/settings_env";
import {
   answeredWith,
   canDegradeToLive,
   type LegAnswer,
   LIVE_ANSWER,
   liveFallbackAnswer,
   makeLegs,
   type RoutedAnswer,
   servedFromOf,
} from "../materialization/serve/leg";
import type { RollupVariantServe } from "../materialization/serve/rollup_variants";
import { answerOf, recordingManifest, variantsOf } from "./query_serving";
import {
   readStringCapabilities,
   recordStringCapabilities,
} from "../materialization/serve/source_capability";

const runnable = {
   tag: "routed",
   runtime: binaryCollationRuntime(),
} as unknown as QueryMaterializer;
const virtualMap = new Map() as unknown as VirtualMap;

// The author's compile the router reads an entry point's gate columns from:
// `gated` reads `acct`, `open` has no gate.
const authorConnection = new DuckDBConnection("duckdb", ":memory:");
const authorModel = new SingleConnectionRuntime({
   connection: authorConnection,
}).loadModel(`##! experimental { givens }
given: ACCT :: number
#(access_filter) acct = $ACCT
source: gated is duckdb.sql("SELECT 1 AS id, CAST(2 AS DECIMAL(20,0)) AS acct")
source: open is duckdb.sql("SELECT 1 AS id, CAST(2 AS DECIMAL(20,0)) AS acct")
#(access_filter) k = $ACCT
source: renamed is open -> { select: id, k is acct }
#(access_filter) k = $ACCT
source: renamed_twice is open -> { select: id, k1 is acct } -> { select: id, k is k1 }
given: ROLE :: string
#(authorize) 'analyst' = $ROLE
source: locked is open
`);
const author = (
   source: "gated" | "open" | "renamed" | "renamed_twice" | "locked",
): QueryMaterializer =>
   authorModel.loadQuery(`run: ${source} -> { select: id }`);
afterAll(async () => {
   await authorConnection.close();
});

const binding = (sourceName: string, extra: Partial<Binding> = {}): Binding =>
   ({
      kind: "persist",
      tier: "database",
      sourceName,
      connectionName: "duckdb",
      virtualHandle: `eid-${sourceName}`,
      tablePath: `t_${sourceName}`,
      // The gate column of the author compile below, stored exactly.
      schema: [{ name: "acct", type: "DECIMAL(38,0)" }],
      ...extra,
   }) as unknown as Binding;

/**
 * A snapshot holding each of `bindings`' column contracts as its build
 * records it: a column's gate exact unless the bind found it held as a
 * double (`retypedColumns`).
 */
const pinnedOver = (bindings: readonly Binding[]) =>
   pin(
      makeSnapshot(
         [],
         {},
         undefined,
         new Map(
            bindings.map((b) => {
               const retyped = b.retypedColumns ?? [];
               const columns = [
                  ...(b.schema ?? []),
                  ...retyped.filter(
                     (r) => !(b.schema ?? []).some((c) => c.name === r.name),
                  ),
               ].flatMap((c) =>
                  c.name && c.type
                     ? [
                          {
                             name: c.name,
                             nativeType: c.type,
                             collation: null,
                             compare: "exact" as const,
                             gateExact: !retyped.some(
                                (r) =>
                                   r.name === c.name &&
                                   !gateColumnTypeExact(r.type, undefined),
                             ),
                          },
                       ]
                     : [],
               );
               return [b.virtualHandle, { v: 1, dialect: "duckdb", columns }];
            }),
         ),
      ),
      new Date(0),
   );

const manifest = (keys: string[]): BuildManifest =>
   ({
      entries: Object.fromEntries(keys.map((k) => [k, { tableName: k }])),
   }) as unknown as BuildManifest;

const legAnswer = (extra: Partial<LegAnswer> = {}): LegAnswer => ({
   runnable,
   tablesRead: undefined,
   shapeBindings: [],
   virtualMap: undefined,
   graftScope: undefined,
   ...extra,
});

function servedRoute(bindings: Binding[]): RouteDecision<LegAnswer> {
   return {
      served: "variant",
      kind: "served",
      runnable,
      extra: legAnswer({
         virtualMap,
         shapeBindings: bindings,
         tablesRead: bindings,
      }),
      considered: [{ kind: "served", outcome: "used" }],
   };
}

const rollupRoute: RouteDecision<LegAnswer> = {
   served: "variant",
   kind: "rollup",
   runnable,
   // As the rollup leg resolves it: a store failure falls to the base.
   extra: legAnswer({
      rollupMember: "orders__by_day",
      storeFailureFallback: "base",
   }),
   considered: [
      { kind: "served", outcome: "skipped", reason: "does_not_answer" },
      { kind: "rollup", outcome: "used" },
   ],
};

describe("Answer", () => {
   it("reads a live route as live, keeping what the router considered", () => {
      const answer = answerOf({
         served: "live",
         considered: [
            { kind: "rollup", outcome: "skipped", reason: "row_level_gate" },
         ],
      });
      expect(answer.leg).toBe("live");
      expect("answer" in answer).toBe(false);
      expect(answer.considered).toHaveLength(1);
      expect(servedFromOf(answer)).toBeUndefined();
   });

   it("reads a served copy route as a database hit with its tables", () => {
      const bindings = [binding("daily")];
      const answer = answerOf(servedRoute(bindings)) as RoutedAnswer;
      expect(answer.leg).toBe("served");
      expect(answer.answer.runnable).toBe(runnable);
      expect(answer.answer.virtualMap).toBe(virtualMap);
      expect(answer.answer.shapeBindings).toEqual(bindings);
      expect(answer.answer.tablesRead).toEqual(bindings);
      expect(servedFromOf(answer)).toBe("database");
   });

   it("reads a database rollup route as a database hit", () => {
      const answer = answerOf(rollupRoute) as RoutedAnswer;
      expect(answer.leg).toBe("rollup");
      expect(answer.answer.rollupMember).toBe("orders__by_day");
      expect(answer.answer.virtualMap).toBeUndefined();
      expect(servedFromOf(answer)).toBe("database");
   });

   it("lets a join-to-rollup answer's query-source table decide whether a failed run degrades (known limitation 26)", () => {
      const rollup = { ...binding("rollup"), kind: "rollup" as const };
      const source = binding("flights", { freshnessFallback: "refuse" });
      const answer = answerOf({
         ...rollupRoute,
         extra: legAnswer({
            rollupMember: "segments__rollup",
            virtualMap,
            shapeBindings: [source, rollup],
         }),
      }) as RoutedAnswer;
      expect(answer.answer.shapeBindings).toEqual([source, rollup]);
      expect(servedFromOf(answer)).toBe("database");
      // The rollup alone would degrade; the query source's table vetoes.
      expect(
         canDegradeToLive(answer, new Error("store down"), {
            hasLiveRunnable: true,
            aborted: false,
         }),
      ).toBe(false);
   });

   it("never mutates: each stage returns a new frozen record", () => {
      const routed = answerOf(servedRoute([binding("daily")])) as RoutedAnswer;
      const failed = liveFallbackAnswer(routed);
      const read = new Set(["k1"]);
      const answered = answeredWith(failed, read);
      expect(Object.isFrozen(LIVE_ANSWER)).toBe(true);
      for (const a of [routed, failed, answered]) {
         expect(Object.isFrozen(a)).toBe(true);
      }
      expect(routed.runFailed).toBe(false);
      expect((failed as RoutedAnswer).runFailed).toBe(true);
      expect(failed.databaseRead.size).toBe(0);
      expect(answered.databaseRead).toBe(read);
      expect(LIVE_ANSWER.databaseRead.size).toBe(0);
   });

   it("reads a failed served copy run answered live as live_fallback, never a hit", () => {
      const answer = liveFallbackAnswer(
         answerOf(servedRoute([binding("daily")])) as RoutedAnswer,
      );
      expect(servedFromOf(answer)).toBe("live_fallback");
   });
});

describe("canDegradeToLive", () => {
   const open = { hasLiveRunnable: true, aborted: false };
   const served = (fallback?: string) =>
      answerOf(
         servedRoute([
            binding("daily", {
               freshnessFallback: fallback,
            } as Partial<Binding>),
         ]),
      );

   it("degrades a served copy answer whose shape's bindings all say live", () => {
      expect(
         canDegradeToLive(served("live"), new Error("store down"), open),
      ).toBe(true);
   });

   it("never degrades a live answer (nothing stored was read)", () => {
      expect(canDegradeToLive(LIVE_ANSWER, new Error("x"), open)).toBe(false);
   });

   it("degrades a database rollup, read through the build manifest, on any store failure", () => {
      expect(
         canDegradeToLive(answerOf(rollupRoute), new Error("x"), open),
      ).toBe(true);
      const given = Object.assign(new Error("bad given"), {
         code: "runtime-given-missing",
      });
      expect(canDegradeToLive(answerOf(rollupRoute), given, open)).toBe(false);
      expect(
         canDegradeToLive(answerOf(rollupRoute), new Error("x"), {
            hasLiveRunnable: true,
            aborted: true,
         }),
      ).toBe(false);
   });

   it("never degrades a client error, an abort, or with no live compile", () => {
      const given = Object.assign(new Error("bad given"), {
         code: "runtime-given-missing",
      });
      expect(canDegradeToLive(served("live"), given, open)).toBe(false);
      expect(
         canDegradeToLive(served("live"), new Error("x"), {
            ...open,
            aborted: true,
         }),
      ).toBe(false);
      expect(
         canDegradeToLive(served("live"), new Error("x"), {
            ...open,
            hasLiveRunnable: false,
         }),
      ).toBe(false);
   });

   it("is decided by the bindings the answer stands for, not by the rest of the file's", () => {
      const [live, refuse] = ["live", "refuse"].map((freshnessFallback) =>
         binding(freshnessFallback, { freshnessFallback } as Partial<Binding>),
      );
      const answer = answerOf(servedRoute([live, refuse]));
      const degrades = (stoodFor: Binding[]) =>
         canDegradeToLive(answer, new Error("store down"), {
            ...open,
            stoodFor,
         });
      expect(degrades([live])).toBe(true);
      expect(degrades([live, refuse])).toBe(false);
   });

   it("lets an authored non-live binding veto the shape", () => {
      expect(canDegradeToLive(served("refuse"), new Error("x"), open)).toBe(
         false,
      );
   });
});

describe("recordingManifest", () => {
   it("records exactly the entries looked up and found", () => {
      const read = new Set<string>();
      const wrapped = recordingManifest(manifest(["a", "b"]), read)!;
      void wrapped.entries["a"];
      void wrapped.entries["missing"];
      expect([...read]).toEqual(["a"]);
   });

   it("does not count any enumeration of the entries as a lookup", () => {
      const read = new Set<string>();
      const wrapped = recordingManifest(manifest(["a", "b"]), read)!;
      // Malloy checks every entry's table path before it compiles. Every
      // enumeration form, in any order, synchronously beside a lookup.
      for (const [, entry] of Object.entries(wrapped.entries)) void entry;
      void Object.values(wrapped.entries);
      void { ...wrapped.entries };
      void Object.assign({}, wrapped.entries);
      void JSON.stringify(wrapped.entries);
      void JSON.stringify(wrapped);
      const held = wrapped.entries;
      for (const key in held) void held[key];
      expect(Object.keys(wrapped.entries)).toEqual(["a", "b"]);
      expect([...read]).toEqual([]);
      // A lookup in the same synchronous step still records, plain or guarded.
      void wrapped.entries["b"];
      expect([...read]).toEqual(["b"]);
      const entries = wrapped.entries;
      if (Object.hasOwn(entries, "a")) void entries["a"];
      expect([...read].sort()).toEqual(["a", "b"]);
   });

   it("keeps the manifest's other fields", () => {
      const read = new Set<string>();
      const wrapped = recordingManifest(
         { ...manifest(["a"]), strict: true } as BuildManifest,
         read,
      )!;
      expect(wrapped.strict).toBe(true);
      expect(Object.keys(wrapped.entries)).toEqual(["a"]);
   });

   it("is undefined for no manifest", () => {
      expect(recordingManifest(undefined, new Set())).toBeUndefined();
   });
});

const kept = new ModelFacts();
// What a bind records for the lookups: the author model's capabilities,
// and each stored table's contract, its strings byte-wise.
beforeAll(async () => {
   recordStringCapabilities(
      kept,
      await readStringCapabilities({
         modelDef: (await authorModel.getModel())._modelDef,
         load: (q) => authorModel.loadQuery(q),
         connection: async () => authorConnection,
      }),
   );
});

describe("the #(rollup) rollup candidate past an entry-point gate (row 1)", () => {
   const pinned = pinnedOver([binding("rollup")]);
   const rollupCandidate = (
      rollupVariants: unknown = {},
      facts: ModelFacts = kept,
   ) =>
      variantsOf(
         makeLegs(pinned, {
            rollupVariants: rollupVariants as RollupVariantServe,
         }),
         {
            queryString: "run: orders -> { aggregate: total }",
            givens: undefined,
            authorRunnable: author("gated"),
            kept: facts,
         },
         pinned,
         { modelPath: "m.malloy" },
      ).find((c) => c.kind === "rollup");

   it("is tried past the gate with gated sources off (G3), and keeps it for a database rollup", async () => {
      const { restore } = installSettings({});
      try {
         const candidate = rollupCandidate();
         expect(candidate?.keepsContracts).toBe(true);
         expect(
            await candidate?.keepsContractsFor?.({
               runnable,
               tablesRead: undefined,
               gateTablesRead: [{ tier: "database" }],
               shapeBindings: [],
            } as never),
         ).toBe(true);
      } finally {
         restore();
      }
   });

   it("answers a total live while how its database compares text is not read", async () => {
      const { restore } = installSettings({});
      try {
         const candidate = rollupCandidate({}, new ModelFacts());
         await expect(
            candidate!.keepsContractsFor!({
               runnable,
               tablesRead: undefined,
               gateTablesRead: [{ tier: "database" }],
               shapeBindings: [],
            } as never),
         ).rejects.toThrow("its source may compare it in another way");
      } finally {
         restore();
      }
   });

   it("carries the variant's graft scope into the answer, for govern()", () => {
      const graftScope = { cacheScope: "rollup" } as unknown as GraftScope;
      const answer = answerOf({
         served: "variant",
         kind: "rollup",
         runnable,
         extra: legAnswer({ rollupMember: "r", graftScope }),
         considered: [],
         pastEntryPointGate: true,
      }) as RoutedAnswer;
      expect(answer.answer.graftScope).toBe(graftScope);
      expect(answer.pastEntryPointGate).toBe(true);
   });
});

describe("the served copy past an entry-point gate under G3 (gated sources off)", () => {
   const database = binding("c", {
      kind: "materialize",
      tier: "database",
      connectionName: "duckdb",
      tablePath: '"c_tbl"',
   });
   const servedCandidate = (
      gateTablesRead: Binding[] | undefined,
      authorRunnable: QueryMaterializer = author("gated"),
      pinned = pinnedOver([database, ...(gateTablesRead ?? [])]),
   ) =>
      variantsOf(
         makeLegs(pinned, {
            servedCopy: {
               hasBindings: () => true,
               loadQuery: async () => ({
                  runnable,
                  virtualMap,
                  bindings: [database],
                  // The exact-match result, which gateTablesRead overrides.
                  tablesRead: [database],
                  gateTablesRead,
                  graftScope: undefined,
               }),
            } as never,
         }),
         {
            queryString: "run: gated -> { aggregate: n }",
            givens: undefined,
            authorRunnable,
            kept,
         },
         pinned,
         { modelPath: "m.malloy" },
      ).find((c) => c.kind === "served")!;
   const withG3 = async <T>(run: () => Promise<T>): Promise<T> => {
      const { restore } = installSettings({
         env: {},
      });
      try {
         return await run();
      } finally {
         restore();
      }
   };

   it("still keeps a database-only answer under G3", async () => {
      await withG3(async () => {
         const candidate = servedCandidate([database]);
         const routed = await candidate.attempt();
         expect(await candidate.keepsContractsFor!(routed.extra!)).toBe(true);
      });
   });

   it("L2: keeps no answer whose gate column a table holds as a float, under any switch", async () => {
      // A database table whose gate column the bind found held as `type`.
      const stored = (type: string) =>
         binding("s", {
            kind: "materialize",
            tablePath: "s_tbl",
            schema: [
               { name: "id", type: "BIGINT" },
               { name: "acct", type: "DECIMAL(38,0)" },
            ],
            retypedColumns: [{ name: "acct", type }],
         });
      const { restore } = installSettings({});
      try {
         for (const [type, keeps] of [
            ["DECIMAL(38,0)", true],
            ["BIGINT", true],
            ["DOUBLE", false],
            ["double precision", false],
            ["FLOAT", false],
         ] as const) {
            const candidate = servedCandidate([stored(type)]);
            expect(
               await candidate.keepsContractsFor!(
                  (await candidate.attempt()).extra!,
               ),
               type,
            ).toBe(keeps);
         }
         // An entry point whose gate reads no float column is unaffected.
         const open = servedCandidate([stored("DOUBLE")], author("open"));
         expect(
            await open.keepsContractsFor!((await open.attempt()).extra!),
         ).toBe(true);
         // A query-shaped entry point whose gate reads a renamed stage
         // output: followed back to the stored column it renames.
         for (const source of ["renamed", "renamed_twice"] as const) {
            for (const [type, keeps] of [
               ["DOUBLE", false],
               ["DECIMAL(38,0)", true],
            ] as const) {
               const c = servedCandidate([stored(type)], author(source));
               expect(
                  await c.keepsContractsFor!((await c.attempt()).extra!),
                  `${source} over ${type}`,
               ).toBe(keeps);
            }
         }
         // A lock reads no column: nothing to prove.
         const lock = servedCandidate(
            [
               binding("s", {
                  kind: "materialize",
                  tablePath: "s_tbl",
                  schema: [{ name: "id", type: "DOUBLE" }],
                  retypedColumns: [{ name: "id", type: "DOUBLE" }],
               }),
            ],
            author("locked"),
         );
         expect(
            await lock.keepsContractsFor!((await lock.attempt()).extra!),
         ).toBe(true);
         // Another column held as a double leaves the gate alone.
         const other = servedCandidate([
            {
               ...database,
               retypedColumns: [{ name: "total", type: "DOUBLE" }],
            },
         ]);
         expect(
            await other.keepsContractsFor!((await other.attempt()).extra!),
         ).toBe(true);
         // An author's compile that cannot be read: the served copy is
         // never answered from (its composite member cannot be checked).
         await expect(
            servedCandidate([stored("DECIMAL(38,0)")], runnable).attempt(),
         ).rejects.toThrow(/composite source/);
      } finally {
         restore();
      }
   });
});
