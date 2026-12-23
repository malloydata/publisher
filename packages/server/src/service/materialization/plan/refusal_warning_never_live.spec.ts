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
async function warningsOf(
   declaration: string,
   table = "t",
   extractReaderStored: ExtractReaderStoredSource[] = [],
   materialization:
      | components["schemas"]["PackageMaterializationConfig"]
      | null = null,
) {
   const pkg = await packages.create(
      `##! experimental.persistence
${declaration}
source: stored is duckdb.table('${table}') -> { group_by: cat }
`,
      {
         readUpstreamSchemas: async (tables: UpstreamTable[]) =>
            Object.fromEntries(
               tables.map((t) => [
                  upstreamTableKey(t),
                  { unread: "catalog_query_failed" } as UpstreamSchemaReading,
               ]),
            ),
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
