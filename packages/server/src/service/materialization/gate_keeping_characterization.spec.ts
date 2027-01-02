// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a stored table keeps its source's gates when read, pinned at each of
 * the three places that decide it: plan (is a table over a gated source built
 * at all), the serve verdict (does a gated entry point send it live), and the
 * router (does a leg get past an entry-point gate). Every combination of kind,
 * v1 or not, and the switches is a row, written against the code as it
 * was before the gate-keeping policy became one table, so that change must
 * leave every row as it is. Rows changed since, by maintainer decision:
 * database `#(materialize)` keeps its own row-level gate under G3 with the
 * gated-sources switch off, as v1 database does. An entry point that only extends a
 * `#(materialize)` source (`secure_persist_*`) has no table of its own: it reads
 * its base's, so it has no row here. A wrong row lets a
 * leg past a veto; `govern()`'s re-proof stays behind every row, and is
 * tested by the routed gate suites.
 *
 * Plan and the serve verdict are read off a real package load (the load
 * worker plans), for two gate shapes: a source's own row-level gate
 * (`#(access_filter)` on the declared source) and a gate above it (an
 * `#(authorize)` entry point over an ungated declared source, the only one
 * published). The plan's own predicate is pinned per kind as well. The
 * router is driven with a fake host whose legs answer with database tables,
 * or none, under an entry-point veto.
 */

import { binaryCollationRuntime } from "../../test_helpers/binary_collation_runtime";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package/load/package_load_pool";
import { installSettings } from "../../test_helpers/settings_env";
import { writeTempPackage } from "../../test_helpers/temp_package";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { ModelFacts } from "../model/version_facts";
import { variantsOf } from "../query/query_serving";
import { recordStringCapabilities } from "./serve/source_capability";
import { type LegContext, makeLegs } from "./serve/leg";
import { routeQuery } from "../query/query_router";
import { makeSnapshot, pin } from "./domain/binding";
import { parseContract } from "./domain/column_contract";
import { contractFor } from "../../test_helpers/contract_fixture";
import { gateEnforcedAtRead } from "./plan/materialization_eligibility";

const DUMP = process.env.GATE_KEEPING_DUMP;

const ROWS = `duckdb.sql("select * from (values (1,'east','A',10.0),(2,'west','B',20.0)) as t(id, region, category, amount)")`;
const KIDS = `duckdb.sql("select * from (values (1, 1, 5.0),(2, 2, 6.0)) as t(kid_id, parent_id, qty)")`;

/**
 * One declaration per kind. `GATE` stands where a source's own gate
 * goes, and is blank for the gate-above shape.
 */
const DECLARATIONS = `
source: kids is ${KIDS} extend { primary_key: kid_id }

GATE
#(materialize) name="persist_col_t"
source: persist_col is ${ROWS} -> { select: * }

GATE
#(materialize) name="mat_col_t"
source: mat_col is ${ROWS} extend { measure: total is amount.sum() }

GATE
#(materialize) name="pair_col_t" inline=["k"]
source: pair_col is ${ROWS} extend {
  primary_key: id
  join_many: k is kids on k.parent_id = id
  measure: kq is k.qty.sum()
}

GATE
source: roll is ${ROWS} extend {
  #(rollup) grain=["category", "region"]
  measure: total_col is amount.sum()
}

GATE
source: roll_v1 is ${ROWS} extend {
  #(rollup) grain=["region"]
  measure: v1_total is amount.sum()
}

GATE
source: views is ${ROWS} extend {
  measure: n is count()
  #(materialize) name="views_col_t"
  view: by_region_col is { group_by: region; aggregate: n }
}
`;

const DECLARED = [
   "persist_col",
   "mat_col",
   "pair_col",
   "roll",
   "roll_v1",
   "views",
];

const SHAPES: Record<"own" | "above", Record<string, string>> = {
   own: {
      "m.malloy":
         "##! experimental { persistence givens access_modifiers }\n" +
         "given: REGION :: string\n" +
         DECLARATIONS.replaceAll("GATE", "#(access_filter) region = $REGION"),
      "index.malloy": `import "m.malloy"\nexport { ${DECLARED.join(", ")} }\n`,
   },
   above: {
      "m.malloy":
         "##! experimental { persistence givens access_modifiers }\n" +
         "given: ROLE :: string\n" +
         DECLARATIONS.replaceAll("GATE", "") +
         DECLARED.map(
            (name) =>
               `\n#(authorize) $ROLE = 'admin'\nsource: secure_${name} is ${name} extend {}\n`,
         ).join(""),
      "index.malloy": `import "m.malloy"\nexport { ${DECLARED.map((n) => `secure_${n}`).join(", ")} }\n`,
   },
};

// A deployment keeps gated sources off: the only switches a load, a plan or
// a leg reads.
const SWITCHES = [{ materialize: true, gatedSources: false }] as const;

function switchLabel(s: { materialize: boolean; gatedSources: boolean }) {
   return `materialize ${s.materialize ? "on" : "off"}, gated sources ${s.gatedSources ? "on" : "off"}`;
}

/**
 * A planned table's row: `planned` or `refused <reason>`, its tier, and its
 * serve verdict with the reason, keyed by the table's source (a rollup's and
 * a view's by its generated name, which is content-addressed).
 */
type Row = string;

async function loadRows(
   files: Record<string, string>,
): Promise<Record<string, Row>> {
   const restore = installSettings({}).restore;
   // A load worker reads its settings once, at spawn, and the plan is
   // computed there: a fresh pool per load, so it reads these.
   await __setPackageLoadPoolForTests(new PackageLoadPool(1));
   const { dir } = writeTempPackage(
      {},
      { prefix: "gate-keeping-", manifest: { name: "pkg" } },
   );
   for (const [name, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, name), text);
   }
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
   );
   try {
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "pkg",
         packagePath: dir,
         connections: config,
      });
      const plan = pkg.getBuildPlan();
      const rows: Record<string, string[]> = {};
      for (const s of Object.values(plan?.sources ?? {})) {
         rows[s.name] = ["planned"];
      }
      for (const s of Object.values(plan?.refusedSources ?? {})) {
         rows[s.name] = [`refused ${s.reason}`];
      }
      const verdicts = (
         pkg.materialization() as unknown as {
            serveVerdicts(): {
               sourceName: string;
               tier: string;
               verdict: string;
               reason?: string;
            }[];
         }
      ).serveVerdicts();
      for (const v of verdicts) {
         const key = v.sourceName;
         if (!rows[key]) continue;
         rows[key].push(
            v.tier,
            v.reason ? `${v.verdict} ${v.reason}` : v.verdict,
         );
      }
      return Object.fromEntries(
         Object.entries(rows)
            .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
            .map(([k, v]) => [k, v.join(" | ")]),
      );
   } finally {
      restore();
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

const dumped: Record<string, unknown> = {};

afterAll(() => {
   if (DUMP) fs.writeFileSync(DUMP, JSON.stringify(dumped, null, 3));
});

/** Plan and serve verdict, per gate shape and switches: see the header. */
const PLAN_AND_VERDICT: Record<string, Record<string, Row>> = {
   "a gate on the declared source, materialize on, gated sources off": {
      mat_col: "planned | database | awaiting_build",
      pair_col: "planned | database | awaiting_build",
      persist_col: "planned | database | awaiting_build",
      // G3 for a database rollup: the base's own gate, proven on its grain.
      roll__rollup__category_region__7617040b:
         "planned | database | awaiting_build",
      roll_v1__rollup__region__b3ca2623: "planned | database | awaiting_build",
      views__by_region_col__view:
         "refused access_filter | database | live refused",
   },
   "a gate above it, materialize on, gated sources off": {
      mat_col: "planned | database | awaiting_build",
      pair_col: "planned | database | awaiting_build",
      persist_col: "planned | database | awaiting_build",
      roll__rollup__category_region__7617040b:
         "planned | database | live row_level_gate",
      roll_v1__rollup__region__b3ca2623:
         "planned | database | live row_level_gate",
      views__by_region_col__view: "planned | database | awaiting_build",
   },
};

describe("gate keeping at plan and at the serve verdict, on a package load", () => {
   let pool: PackageLoadPool;
   beforeAll(async () => {
      pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
   });
   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });

   for (const shape of ["own", "above"] as const) {
      for (const s of SWITCHES) {
         const label = `a gate ${shape === "own" ? "on the declared source" : "above it"}, ${switchLabel(s)}`;
         it(
            label,
            async () => {
               const rows = await loadRows(SHAPES[shape]);
               if (DUMP) dumped[`plan ${label}`] = rows;
               else expect(rows).toEqual(PLAN_AND_VERDICT[label]);
            },
            60_000,
         );
      }
   }
});

/** The plan's own predicates, per kind, v1 or not, and switches. */
const PLAN_PREDICATES: Record<string, Record<string, boolean>> = {
   "materialize on, gated sources off": {
      "persist (v1), database": false,
      "materialize, database": true,
      "materialize, database, an inherited row filter": false,
      "materialize, database, a gate not row-level": false,
      "materialize, database, a gate not its own": false,
      "rollup, database": false,
      "rollup, database, ungated base": false,
      "rollup (v1), database": false,
   },
};

describe("gate keeping at plan, per kind", () => {
   const ID = "s@m.malloy";
   const gate = {
      classification: "row_level" as const,
      attributed: true,
   };
   // The one table `ID` the gate is asked about, as the plan records it.
   const table = (plan: Record<string, unknown>) => ({
      tables: { [ID]: plan },
   });
   const inputs: Record<string, Parameters<typeof gateEnforcedAtRead>[1]> = {
      "persist (v1), database": table({ kind: "persist", gate }),
      "materialize, database": table({
         kind: "materialize",
         materialize: {},
         gate,
      }),
      "materialize, database, an inherited row filter": table({
         kind: "materialize",
         materialize: {},
         gate: { ...gate, inheritedRowFilter: true },
      }),
      "materialize, database, a gate not row-level": table({
         kind: "materialize",
         materialize: {},
         gate: { classification: "unclassified", attributed: true },
      }),
      "materialize, database, a gate not its own": table({
         kind: "materialize",
         materialize: {},
         gate: { ...gate, attributed: false },
      }),
      "rollup, database": table({
         kind: "rollup",
         rollup: { variant: true, baseGated: true },
      }),
      "rollup, database, ungated base": table({
         kind: "rollup",
         rollup: { variant: true, baseGated: false },
      }),
      "rollup (v1), database": table({
         kind: "rollup",
         rollup: { baseGated: true },
      }),
   } as unknown as Record<string, Parameters<typeof gateEnforcedAtRead>[1]>;

   for (const s of SWITCHES) {
      {
         const label = switchLabel(s);
         it(label, () => {
            const restore = installSettings({}).restore;
            try {
               const rows = Object.fromEntries(
                  Object.entries(inputs).map(([row, plan]) => [
                     row,
                     gateEnforcedAtRead(ID, plan),
                  ]),
               );
               if (DUMP) dumped[`predicate ${label}`] = rows;
               else expect(rows).toEqual(PLAN_PREDICATES[label]);
            } finally {
               restore();
            }
         });
      }
   }
});

/** The router under an entry-point veto, per leg, tables read, and switches. */
const ROUTER: Record<string, Record<string, string>> = {
   "materialize on, gated sources off, the database rule on (as every model passes it)":
      {
         "view, database tables": "skipped row_level_gate",
         "view, no table": "skipped row_level_gate",
         "rollup, database tables": "used, past the gate",
         // Nothing says what such a table holds.
         "rollup, no table": "skipped does_not_answer",
         "served, database tables": "used, past the gate",
         "served, no table": "skipped row_level_gate",
      },
};

describe("gate keeping at the router, under an entry-point veto", () => {
   const table = (): {
      kind: string;
      tier: "database";
      sourceName: string;
      tablePath: string;
      virtualHandle: string;
      schema: { name: string; type: string }[];
   } => ({
      kind: "materialize",
      tier: "database",
      sourceName: "t_database",
      tablePath: "t_database",
      virtualHandle: "t_database",
      schema: [{ name: "id", type: "BIGINT" }],
   });
   const reads: Record<string, ReturnType<typeof table>[]> = {
      "database tables": [table()],
      "no table": [],
   };
   const runnable = { runtime: binaryCollationRuntime() } as never;
   // The author's compile the router lists the gate's columns from: a source
   // with a row filter on `id`, so the gate reads a column and the rows
   // below are the policy's (a gate reading no column, a lock alone,
   // is `gatesReadNoColumn`, in gate_policy.spec.ts).
   const authorRunnable = {
      getPreparedQuery: async () => ({
         _query: { structRef: "s", pipeline: [] },
         _modelDef: {
            name: "m",
            exports: [],
            // The gate's given, a number: the gate compares no string.
            givens: { "given/ID": { name: "ID", type: { type: "number" } } },
            contents: {
               s: {
                  type: "table",
                  name: "s",
                  tablePath: "s",
                  connection: "duckdb",
                  dialect: "duckdb",
                  fields: [{ name: "id", type: "number" }],
                  annotations: {
                     notes: [{ text: "#(access_filter) id = $ID\n" }],
                  },
               },
            },
         },
      }),
   } as never;

   // What a bind records of the source's database: a DuckDB one that sets no
   // default collation and holds no `COLLATE`, so it compares text as a
   // build did.
   const kept = new ModelFacts();
   recordStringCapabilities(kept, {
      connections: new Map([
         [
            "duckdb",
            {
               dialect: "duckdb",
               noDefaultCollation: true,
               noCollateDefinitions: true,
            },
         ],
      ]),
      sources: new Map(),
   });

   function host(tables: ReturnType<typeof table>[]): Required<LegContext> {
      return {
         servedCopy: {
            hasBindings: () => true,
            loadQuery: async () => ({
               runnable,
               virtualMap: new Map(),
               bindings: tables,
               tablesRead: tables,
            }),
         },
         rollupVariants: {
            attempt: async () => ({
               runnable,
               rollupSourceName: "r",
               ...(tables[0] ? { binding: tables[0] } : {}),
               bindings: tables,
            }),
         },
         persistedViews: {
            calledView: () => "v",
            attempt: async () => ({
               runnable,
               table: { sourceName: "v" },
               graftScope: {},
               ...(tables[0] ? { binding: tables[0] } : {}),
            }),
         },
      } as unknown as Required<LegContext>;
   }

   for (const s of SWITCHES) {
      const label = `${switchLabel(s)}, the database rule on (as every model passes it)`;
      it(label, async () => {
         const restore = installSettings({}).restore;
         try {
            const rows: Record<string, string> = {};
            for (const leg of ["view", "rollup", "served"] as const) {
               for (const [read, tables] of Object.entries(reads)) {
                  // Each table's contract, as its build records it: its
                  // gate column exact.
                  const pinned = pin(
                     makeSnapshot(
                        [],
                        {},
                        undefined,
                        new Map(
                           tables.map((t) => [
                              t.virtualHandle,
                              parseContract(contractFor(t.schema))!,
                           ]),
                        ),
                     ),
                     new Date(0),
                  );
                  const legs = host(tables);
                  const candidates = variantsOf(
                     makeLegs(pinned, {
                        ...(leg === "served"
                           ? { servedCopy: legs.servedCopy }
                           : {}),
                        ...(leg === "rollup"
                           ? { rollupVariants: legs.rollupVariants }
                           : {}),
                        ...(leg === "view"
                           ? { persistedViews: legs.persistedViews }
                           : {}),
                     }),
                     {
                        queryString: "run: s -> v",
                        givens: undefined,
                        authorRunnable,
                        kept,
                     },
                     pinned,
                     { modelPath: "m.malloy" },
                  );
                  const decision = await routeQuery(
                     candidates,
                     async () => "entry_point",
                     { recordMetrics: false },
                  );
                  const c = decision.considered[0];
                  // A use under the veto is a use past the gate, which is
                  // what sends the answer to `govern()` to graft and prove.
                  expect(
                     decision.served === "variant" &&
                        decision.pastEntryPointGate === true,
                  ).toBe(c.outcome === "used");
                  rows[`${leg}, ${read}`] =
                     c.outcome === "used"
                        ? "used, past the gate"
                        : `skipped ${c.reason}`;
               }
            }
            if (DUMP) dumped[`router ${label}`] = rows;
            else expect(rows).toEqual(ROUTER[label]);
         } finally {
            restore();
         }
      });
   }
});
