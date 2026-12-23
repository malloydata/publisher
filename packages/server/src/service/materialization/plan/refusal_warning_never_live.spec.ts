// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Issue #2964: a refusal's load warning says whether the refused table may be
// answered live, and says so explicitly when the plan does not know, so a
// consumer never records an unknown as `false`.

import { afterEach, describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import type { components } from "../../../api";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import type { ExtractReaderStoredSource } from "../domain/plan_input";
import {
   type UpstreamSchemaReading,
   type UpstreamTable,
   upstreamTableKey,
} from "../domain/upstream_schemas";
import {
   annotationFindingWarnings,
   persistRefusalWarnings,
} from "../package_warnings";
import { derivePackagePlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const packages = tempBuildPlanPackages();
afterEach(() => packages.cleanup());

/** The refusal warnings of `stored`, a source whose upstream `table` cannot be read. */
function warningsOf(
   declaration: string,
   table = "t",
   extractReaderStored: ExtractReaderStoredSource[] = [],
   materialization:
      | components["schemas"]["PackageMaterializationConfig"]
      | null = null,
) {
   return refusalsOf(
      `${declaration}
source: stored is duckdb.table('${table}') -> { group_by: cat }
`,
      materialization,
      table,
      extractReaderStored,
   );
}

/** The refusal warnings of a package whose one model is `model`. */
async function refusalsOf(
   model: string,
   materialization:
      | components["schemas"]["PackageMaterializationConfig"]
      | null = null,
   table = "t",
   extractReaderStored: ExtractReaderStoredSource[] = [],
   catalog: "unread" | "not read" = "unread",
) {
   const pkg = await packages.create(
      `##! experimental { persistence givens }
${model}`,
      {
         ...(catalog === "unread"
            ? {
                 readUpstreamSchemas: async (tables: UpstreamTable[]) =>
                    Object.fromEntries(
                       tables.map((t) => [
                          upstreamTableKey(t),
                          {
                             unread: "catalog_query_failed",
                          } as UpstreamSchemaReading,
                       ]),
                    ),
              }
            : {}),
         extractReaderStored: async () => extractReaderStored,
      },
   );
   const duckdb = await pkg.getMalloyConnection("duckdb");
   await duckdb.runSQL(`CREATE OR REPLACE TABLE ${table} AS SELECT 'a' AS cat`);
   const plan = derivePackagePlan(
      await compilePackageBuildPlan(pkg),
      materialization,
   );
   // Every refusal is a record: no finding left beside them is one.
   expect(annotationFindingWarnings(plan.annotationFindings)).toEqual([]);
   return persistRefusalWarnings(
      plan.plan,
      plan.refusedRollups,
      plan.materializePlans,
      plan.refusalNotices,
      {},
      undefined,
      new Set(plan.neverLiveUnknown),
   ).map((w) => ({ reason: w.reason, neverLive: w.neverLive }));
}

describe("a refusal warning's neverLive", () => {
   it("is true for a source declared refuse", async () => {
      expect(
         await warningsOf(
            '#(materialize) name="s" freshness.window="1d" freshness.fallback="refuse"',
         ),
      ).toEqual([{ reason: "upstream_unread", neverLive: true }]);
   });

   it("is true for a source the package's default refuses", async () => {
      expect(
         await warningsOf('#(materialize) name="s"', "t", [], {
            freshness: { window: "1d", fallback: "refuse" },
         }),
      ).toEqual([{ reason: "upstream_unread", neverLive: true }]);
   });

   for (const [what, freshness] of [
      ["falls back live", ' freshness.window="1d" freshness.fallback="live"'],
      ["declares no freshness", ""],
   ])
      it(`is false, and present, for a source that ${what}`, async () => {
         expect(
            await warningsOf(`#(materialize) name="s"${freshness}`),
         ).toEqual([{ reason: "upstream_unread", neverLive: false }]);
      });

   it("is null when the plan did not resolve the refused source's freshness", async () => {
      expect(
         await warningsOf(
            '#(materialize) name="s" freshness.window="1d" freshness.fallback="refuse"',
            "orders__xaaaaaaaaaaaaaaaa",
         ),
      ).toEqual([{ reason: "upstream_unread", neverLive: null }]);
   });

   // Refused before a table is planned: only the declaration says.
   const GIVEN =
      "given: C :: string is 'a'\nsource: raw is duckdb.table('t')\n";
   const REFUSED_BEFORE_PLANNED: Record<string, (keys: string) => string> = {
      "a source": (keys) => `##! experimental.parameters
#(materialize) name="s"${keys}
source: s(p::string) is duckdb.table('t') extend { where: cat = p }
`,
      "a view": (keys) => `${GIVEN}source: v is raw extend {
  #(materialize)${keys}
  view: by_cat is { where: cat = $C; group_by: cat }
}
`,
      "a query": (keys) => `${GIVEN}#(materialize)${keys}
query: q is raw -> { where: cat = $C; group_by: cat }
`,
      "a rollup of a private measure": (
         keys,
      ) => `##! experimental.access_modifiers
source: r is duckdb.table('t') extend {
  #(rollup) grain=[cat]${keys}
  private measure: n is count()
}
`,
      "a rollup that reads a given": (keys) => `${GIVEN}source: base is raw -> {
  where: cat = $C
  group_by: cat
} extend {
  #(rollup) grain=[cat]${keys}
  measure: n is count()
}
`,
   };
   const REFUSE = ' freshness.window="1d" freshness.fallback="refuse"';
   const LIVE = ' freshness.window="1d" freshness.fallback="live"';
   const PACKAGE = { freshness: { window: "1d", fallback: "refuse" as const } };
   for (const [what, model] of Object.entries(REFUSED_BEFORE_PLANNED)) {
      it(`is what the declaration or the package says for ${what} refused before it is planned`, async () => {
         const neverLive = async (
            keys: string,
            materialization?: typeof PACKAGE,
         ) =>
            (await refusalsOf(model(keys), materialization)).map(
               (w) => w.neverLive,
            );
         expect(await neverLive("")).toEqual([false]);
         expect(await neverLive(REFUSE)).toEqual([true]);
         expect(await neverLive("", PACKAGE)).toEqual([true]);
         expect(await neverLive(LIVE, PACKAGE)).toEqual([false]);
      });
   }

   it("is its base's table's for a refused rollup over a stored base", async () => {
      expect(
         await refusalsOf(
            `##! experimental.access_modifiers
#(materialize) name="s"${REFUSE}
source: s is duckdb.table('t') -> { group_by: cat } extend {
  #(rollup) grain=[cat]
  private measure: n is count()
}
`,
            null,
            "t",
            [],
            "not read",
         ),
      ).toEqual([{ reason: "hidden_field", neverLive: true }]);
   });

   it("is declared in the API as a boolean that may be null", () => {
      const spec = parse(
         readFileSync(
            resolve(import.meta.dir, "../../../../../..", "api-doc.yaml"),
            "utf8",
         ),
      );
      const warning = spec.components.schemas.PackageWarning;
      expect(warning.properties.neverLive.type).toEqual(["boolean", "null"]);
      expect(warning.required).not.toContain("neverLive");
   });
});
