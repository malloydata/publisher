// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The inlined join_one uniqueness check reads the relation the build reads
 * (docs/inputs.md, Appendix D, I10): a build over a joined `#(materialize)`
 * side reads that side's table, so its check, on a host-driven run as on an
 * auto-run, counts that table's keys, never the origin beside it.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { sourcesIn } from "../../../test_helpers/materialization_test_fixtures";
import { planAddresses } from "../plan/addressing";
import { compilePackageBuildPlan } from "../plan/build_plan_compile";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import { InstructedBuild } from "./instructed_build";
import { type BuildEnvironment } from "./build_upstreams";
import { buildSource } from "./source_build";

const packages = tempBuildPlanPackages();
afterEach(async () => {
   await packages.cleanup();
});

const MODEL = `source: regions_raw is duckdb.table('regions_src')
#(materialize)
source: regions is regions_raw extend {
  primary_key: code
}
#(materialize) inline=["regions"]
source: orders is duckdb.table('orders_src') extend {
  join_one: regions with region
}
`;

const SEED = [
   "CREATE OR REPLACE TABLE regions_src AS SELECT * FROM (VALUES ('east', 'East', TIMESTAMP '2026-01-01 00:00:00'), ('west', 'West', TIMESTAMP '2026-01-01 00:00:00')) AS t(code, label, loaded_at)",
   "CREATE OR REPLACE TABLE orders_src AS SELECT * FROM (VALUES (1, 'east', 10.0), (2, 'west', 20.0)) AS t(id, region, amount)",
];

const INCREMENTAL = `source: regions_raw is duckdb.table('regions_src')
#(materialize) refresh="incremental" watermark="loaded_at"
source: regions is regions_raw extend {
  primary_key: code
}
#(materialize) inline=["regions"]
source: orders is duckdb.table('orders_src') extend {
  join_one: regions with region
}
`;

/**
 * Each case's builds are new ones: a re-sent generation of a table already
 * built would answer "already built" (already_built.ts) over the tables an
 * earlier case left in the shared DuckDB.
 */
let nextGeneration = 1;

/** `regions` built by one run; then `orders`, by another, over it. */
async function hostDriven(model = MODEL, orchestrated = true) {
   const generation = nextGeneration++;
   const pkg = await packages.create(model);
   const duckdb = (await pkg.getMalloyConnection(
      "duckdb",
   )) as unknown as MalloyConnection;
   for (const sql of SEED) await duckdb.runSQL(sql);
   const compiled = await compilePackageBuildPlan(pkg);
   const planned = planAddresses(compiled);
   const byName = new Map(
      Object.entries(sourcesIn(compiled)).map(([id, s]) => [s.name, id]),
   );
   const orders = compiled.tables[byName.get("orders")!]?.materialize;
   expect(orders?.joinedStored?.map((j) => j.sourceName)).toEqual(["regions"]);
   const environment = {
      getApiConnection: () => ({ name: "duckdb", type: "duckdb" }),
      getEnvironmentName: () => "env",
      getEnvironmentPath: () => pkg.getPackagePath(),
   } as unknown as BuildEnvironment;
   const build = new InstructedBuild({
      buildOneSource: (options) => buildSource(options),
      tableNotOwned: async () => undefined,
   });
   // A host's instruction names the source: an orchestrated build.
   const instruction = (name: string): BuildInstruction =>
      ({
         ...(orchestrated ? { sourceID: byName.get(name) } : {}),
         sourceEntityId: planned[byName.get(name)!],
         materializedTableId: `mt-${name}`,
         generation,
         physicalTableName: `${name}_t`,
         realization: "COPY",
      }) as BuildInstruction;
   const run = (
      name: string,
      seedEntries: Record<string, ManifestEntry>,
      incremental?: unknown,
   ) =>
      build.run({
         // The run's incremental declarations: `regions` refreshes in place.
         ...(incremental ? { incremental: incremental as never } : {}),
         compiled,
         environment,
         instructions: [instruction(name)],
         seedEntries,
         signal: new AbortController().signal,
         priorRefusals: [],
         hostInstructed: orchestrated,
      });
   const regions = await run("regions", {});
   expect(regions.failures).toEqual({});
   return {
      duckdb,
      compiled,
      buildOrders: () =>
         run(
            "orders",
            regions.entries,
            model === INCREMENTAL
               ? {
                    declarations: { [byName.get("regions")!]: {} },
                    reseed: false,
                    now: new Date(),
                 }
               : undefined,
         ),
   };
}

describe("a host-driven build's inlined join_one check over a joined stored side", () => {
   it(
      "refuses a key the stored side holds twice, though the origin holds it once",
      async () => {
         const s = await hostDriven();
         await s.duckdb.runSQL(
            "INSERT INTO regions_t SELECT 'east', 'Dup', TIMESTAMP '2026-01-01 00:00:00'",
         );
         // Its one build failed, so the run fails, naming why.
         const refused = await s.buildOrders().then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(String((refused as Error)?.message)).toContain(
            "it inlines the join_one 'regions', but the joined source holds a 'code' value more than once",
         );
      },
      { timeout: 60000 },
   );

   it(
      "builds when only the origin holds a key twice, since the build reads the stored side",
      async () => {
         const s = await hostDriven();
         await s.duckdb.runSQL(
            "INSERT INTO regions_src VALUES ('east', 'Dup', TIMESTAMP '2026-01-01 00:00:00')",
         );
         const result = await s.buildOrders();
         expect(result.failures).toEqual({});
         expect(
            (
               await s.duckdb.runSQL(
                  "SELECT count(*)::INTEGER AS n FROM orders_t",
               )
            ).rows,
         ).toEqual([{ n: 2 }]);
      },
      { timeout: 60000 },
   );
});

describe("an inlined join_one check over a joined incremental stored side", () => {
   for (const orchestrated of [true, false]) {
      it(
         `refuses a key its table holds twice, though the origin holds it once (${orchestrated ? "host-driven" : "auto-run"})`,
         async () => {
            const s = await hostDriven(INCREMENTAL, orchestrated);
            await s.duckdb.runSQL(
               "INSERT INTO regions_t SELECT 'east', 'Dup', TIMESTAMP '2026-01-01 00:00:00'",
            );
            const refused = await s.buildOrders().then(
               () => undefined,
               (e: unknown) => e,
            );
            expect(String((refused as Error)?.message)).toContain(
               "it inlines the join_one 'regions', but the joined source holds a 'code' value more than once",
            );
         },
         { timeout: 60000 },
      );
   }
});

describe("an inlined join_one check that cannot be compiled over the stored side", () => {
   it(
      "refuses the build rather than check the origin in its place",
      async () => {
         const s = await hostDriven();
         const compilers = s.compiled.keyCheckCompilers as Map<string, unknown>;
         expect(compilers.size).toBeGreaterThan(0);
         for (const key of [...compilers.keys()]) {
            compilers.set(key, async () => {
               throw new Error("the check did not compile");
            });
         }
         const refused = await s.buildOrders().then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(String((refused as Error)?.message)).toContain(
            "its uniqueness check could not be decided or compiled over the joined source's stored table the build reads",
         );
      },
      { timeout: 60000 },
   );
});
