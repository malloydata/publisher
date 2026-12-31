// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A persisted view or named query refused by a compile-time gate is warned in
// the spelling its author declared it with: `#(materialize)` gives
// `materialize-view-not-built` / `materialize-query-not-built`, `#@ persist`
// keeps `persist-view-not-built` / `persist-query-not-built`. Its message
// names the author's object (view `v` of source `s`, query `q`), never the
// generated build source (`s__v__view`, `q__query`), and gives the remedy in
// the declared spelling.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   MalloyConfig,
   Runtime,
   type PersistSource,
} from "@malloydata/malloy";
import {
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { MaterializationEligibilityError } from "../../../errors";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { installSettings } from "../../../test_helpers/settings_env";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { persistRefusalWarnings } from "../package_warnings";
import { plannedSources } from "./addressing";
import { derivePackagePlan, notBuiltOfMechanism } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";
import { planCollisions, refusalCodeOf } from "./load_gate_text";
import {
   assertTierEligible,
   type TierGateInputs,
} from "./materialization_eligibility";

type Spelling = "materialize" | undefined;
const SPELLINGS: Spelling[] = ["materialize", undefined];
const sigil = (s: Spelling) => (s ? "#(materialize)" : "#@ persist");

const COMPANION = testFileURL("p", "m.malloy.persist-view.malloy");
const VIEW_ID = `tq__v1__view@${COMPANION}`;
const QUERY_ID = `q1__query@${COMPANION}`;

/** The plan inputs naming the view `tq -> v1` and the query `q1`. */
function inputs(spelling: Spelling): TierGateInputs {
   const table = { kind: "view" as const, ...(spelling ? { spelling } : {}) };
   return {
      tables: { [VIEW_ID]: table, [QUERY_ID]: table },
      persistedViews: { [VIEW_ID]: { sourceName: "tq", viewName: "v1" } },
      persistedQueries: { [QUERY_ID]: { queryName: "q1" } },
   };
}

/** `source` as a persisted result's build source at `sourceID`. */
function asBuildSource(
   source: PersistSource,
   sourceID: string,
   overrides: Record<string, unknown> = {},
): PersistSource {
   const name = sourceID.split("@")[0];
   return new Proxy(source, {
      get: (target, key) => {
         if (key === "sourceID") return sourceID;
         if (key === "name") return name;
         if (typeof key === "string" && key in overrides) {
            return overrides[key];
         }
         return Reflect.get(target, key, target);
      },
   });
}

function refusalOf(run: () => void): MaterializationEligibilityError {
   try {
      run();
   } catch (err) {
      return err as MaterializationEligibilityError;
   }
   throw new Error("expected a refusal");
}

/** What each message must say, for the view and the query, by spelling. */
const SUBJECTS = [
   {
      id: VIEW_ID,
      label: (s: Spelling) => `${sigil(s)} view 'v1' of source 'tq'`,
      generated: "tq__v1__view",
   },
   {
      id: QUERY_ID,
      label: (s: Spelling) => `${sigil(s)} query 'q1'`,
      generated: "q1__query",
   },
];

describe("a refused persisted view or query: its code follows its spelling", () => {
   for (const spelling of SPELLINGS) {
      const view = spelling
         ? "materialize-view-not-built"
         : "persist-view-not-built";
      const query = spelling
         ? "materialize-query-not-built"
         : "persist-query-not-built";

      it(`refusalCodeOf: ${sigil(spelling)} view and query`, () => {
         const names = {
            persistedViews: {
               [VIEW_ID]: spelling ? { spelling } : {},
            },
            persistedQueries: {
               [QUERY_ID]: spelling ? { spelling } : {},
            },
         };
         expect(refusalCodeOf(VIEW_ID, "tq__v1__view", names)).toBe(view);
         expect(refusalCodeOf(QUERY_ID, "q1__query", names)).toBe(query);
      });

      it(`notBuiltOfMechanism: ${sigil(spelling)} view and query`, () => {
         const table = (sourceID: string) => ({
            kind: "view" as const,
            source: { sourceID } as PersistSource,
            ...(spelling ? { spelling } : {}),
         });
         const route = spelling ?? "@";
         expect(notBuiltOfMechanism(table(VIEW_ID), false)).toEqual({
            route,
            code: view,
         });
         expect(notBuiltOfMechanism(table(QUERY_ID), true)).toEqual({
            route,
            code: query,
         });
      });

      it(`a collision's code: ${sigil(spelling)} views, and queries`, () => {
         const member = (sourceID: string, n: number) => ({
            name: sourceID.split("@")[0],
            sourceID,
            connectionName: "duckdb",
            sourceEntityId: `addr${n}`,
            annotationFields: { name: "shared_table" },
         });
         for (const [kind, ids, code] of [
            ["view", [VIEW_ID, `tq__v2__view@${COMPANION}`], view],
            ["query", [QUERY_ID, `q2__query@${COMPANION}`], query],
         ] as const) {
            const plan = {
               graphs: [],
               sources: Object.fromEntries(
                  ids.map((id, n) => [id, member(id, n)]),
               ),
            };
            const names =
               kind === "view"
                  ? {
                       persistedViews: Object.fromEntries(
                          ids.map((id) => [id, spelling ? { spelling } : {}]),
                       ),
                    }
                  : {
                       persistedQueries: Object.fromEntries(
                          ids.map((id) => [id, spelling ? { spelling } : {}]),
                       ),
                    };
            const collisions = planCollisions(
               plan as never,
               undefined,
               false,
               names,
            );
            expect(collisions.map((c) => c.code)).toEqual([code]);
            // Named for what they are, whichever spelling declared them.
            for (const c of collisions) {
               expect(c.message).toStartWith("Stored sources ");
               expect(c.enforced).not.toContain("#@ persist sources");
            }
         }
      });
   }
});

describe("a refused persisted view or query: its message names the author's object, in its spelling", () => {
   const ROOT = testFileURL("spelling/");
   let gated: PersistSource;
   let plain: PersistSource;
   let restore: (() => void) | undefined;
   beforeAll(async () => {
      const duckdb = new DuckDBConnection("duckdb", ":memory:");
      const connections = new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      );
      const model = `##! experimental { persistence givens }
given: GROUPS :: number[]
#(access_filter) org_id in $GROUPS
source: orders is duckdb.sql("SELECT 10 AS amount, 'A' AS category, 1 AS org_id")

#@ persist
source: by_category is orders -> {
  group_by: category
  aggregate: total is amount.sum()
}
#@ persist
source: plain is duckdb.sql("SELECT 1 AS id") -> { group_by: id }`;
      const urlReader = new InMemoryURLReader(
         new Map([[`${ROOT}m.malloy`, model]]),
      );
      const runtime = new Runtime({ urlReader, connections });
      const compiled = await runtime
         .loadModel(new URL(`${ROOT}m.malloy`), {
            importBaseURL: new URL(ROOT),
         })
         .getModel();
      const byName: Record<string, PersistSource> = {};
      for (const source of plannedSources(
         await runtime.getBuildTargets(compiled),
      )) {
         byName[source.name] = source;
      }
      gated = byName.by_category;
      plain = byName.plain;
   });
   beforeEach(() => {
      restore = installSettings({ env: {} }).restore;
   });
   afterEach(() => restore?.());

   for (const spelling of SPELLINGS) {
      for (const subject of SUBJECTS) {
         it(`the gate: ${subject.label(spelling)}`, () => {
            const err = refusalOf(() =>
               assertTierEligible(
                  asBuildSource(gated, subject.id),
                  inputs(spelling),
               ),
            );
            expect(err.message).toStartWith(
               `${subject.label(spelling)} cannot be materialized (database)`,
            );
            expect(err.message).not.toContain(subject.generated);
         });

         it(`env_reference: ${subject.label(spelling)}`, () => {
            const annotations = {
               forRoute: (route: string) =>
                  route === "@" ? [{ text: "#@ persist name=@env.X\n" }] : [],
            };
            const err = refusalOf(() =>
               assertTierEligible(
                  asBuildSource(plain, subject.id, { annotations }),
                  inputs(spelling),
               ),
            );
            expect(err.reason).toBe("env_reference");
            expect(err.message).toStartWith(
               `${subject.label(spelling)} cannot be materialized: its ` +
                  `\`${sigil(spelling)}\` line reads the server's environment`,
            );
            expect(err.message).not.toContain(subject.generated);
            expect(err.message).not.toContain("'#@' lines");
         });

         it(`connection_cannot_hold_table: ${subject.label(spelling)}`, () => {
            const source = fakeSource({
               name: subject.generated,
               sourceEntityId: `${subject.generated}-addr`,
               connectionName: "mssql",
               dialectName: "sqlserver",
            });
            (source as unknown as { sourceID: string }).sourceID = subject.id;
            const err = refusalOf(() =>
               assertTierEligible(source, inputs(spelling)),
            );
            expect(err.reason).toBe("connection_cannot_hold_table");
            expect(err.message).toStartWith(
               `${subject.label(spelling)} cannot be materialized (database)`,
            );
            expect(err.message).toContain(
               `Remove its \`${sigil(spelling)}\` line`,
            );
            expect(err.message).not.toContain(subject.generated);
         });
      }
   }
});

/** A DuckDB connection compiled as BigQuery's dialect: the plan only reads its dialect. */
class BigQueryDialectConnection extends DuckDBConnection {
   get dialectName(): string {
      return "standardsql";
   }
}

describe("needs_qualified_name on a persisted view or query, both spellings, end to end", () => {
   const packages = tempBuildPlanPackages();
   let restore: (() => void) | undefined;
   beforeEach(() => {
      restore = installSettings({ env: {} }).restore;
   });
   afterEach(async () => {
      restore?.();
      await packages.cleanup();
   });

   it(
      "warns each in its own spelling's code, naming the author's object and the remedy in that spelling",
      async () => {
         const connection = new BigQueryDialectConnection("bq", ":memory:");
         const connections = new FixedConnectionMap(
            new Map([[connection.name, connection]]),
            connection.name,
         );
         const malloyConfig = new MalloyConfig({ connections: {} });
         malloyConfig.wrapConnections(() => connections);
         const pkg = await packages.create(
            {
               "m.malloy": `##! experimental.persistence
source: base is bq.sql("SELECT 1 AS id, 'a' AS cat")
source: tq is base extend {
  #@ persist
  view: pv is { group_by: cat }
  #(materialize)
  view: mv is { group_by: cat }
}
#@ persist
query: pq is base -> { aggregate: n is count() }
#(materialize)
query: mq is base -> { aggregate: n is count() }
`,
            },
            {
               getMalloyConfig: () => malloyConfig,
               getMalloyConnection: async () => connection,
            },
         );
         const compiled = await compilePackageBuildPlan(pkg);
         const outcome = derivePackagePlan(compiled, null);
         expect(
            Object.values(outcome.persistedQueries)
               .map((q) => [q.queryName, q.spelling])
               .sort(),
         ).toEqual([
            ["mq", "materialize"],
            ["pq", undefined],
         ]);
         const warnings = persistRefusalWarnings(
            outcome.plan,
            outcome.refusedRollups,
            outcome.materializePlans,
            outcome.refusalNotices,
            {
               persistedViews: outcome.persistedViews,
               persistedQueries: outcome.persistedQueries,
            },
         );
         const by: Record<string, (typeof warnings)[number] | undefined> =
            Object.fromEntries(warnings.map((w) => [w.subject, w]));
         expect(
            Object.fromEntries(
               Object.entries(by).map(([s, w]) => [s, w?.code]),
            ),
         ).toEqual({
            "tq -> pv": "persist-view-not-built",
            "tq -> mv": "materialize-view-not-built",
            pq: "persist-query-not-built",
            mq: "materialize-query-not-built",
         });
         const persistRemedy = /in place of its `#@ persist` line/;
         const materializeRemedy =
            /Name a dataset on its `#\(materialize\)`: `#\(materialize\) name="dataset\.table"`\./;
         for (const [subject, label, remedy] of [
            ["tq -> pv", "#@ persist view 'pv' of source 'tq'", persistRemedy],
            [
               "tq -> mv",
               "#(materialize) view 'mv' of source 'tq'",
               materializeRemedy,
            ],
            ["pq", "#@ persist query 'pq'", persistRemedy],
            ["mq", "#(materialize) query 'mq'", materializeRemedy],
         ] as const) {
            const message = by[subject]?.message ?? "";
            expect(message).toStartWith(`${label} cannot be materialized`);
            expect(message).toMatch(remedy);
            expect(message).not.toMatch(/__(view|query)/);
         }
      },
      { timeout: 60000 },
   );
});
