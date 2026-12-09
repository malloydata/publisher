// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A view or named query stored as of its build is warned about in the
// spelling its author wrote: `#(materialize)` on one is
// `materialize-reads-current-time`, worded for `#(materialize)`, and
// `#@ persist` on one stays `persist-reads-current-time`.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { asOfBuildWarnings } from "../package_warnings";
import { derivePackagePlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const MODEL = `##! experimental.persistence
source: ev is duckdb.sql("SELECT 1 AS id, now() AS ts")
source: viewed is ev extend {
  #(materialize)
  view: recent_m is { where: ts > now - 7 days; select: id }
  #@ persist
  view: recent_p is { where: ts > now - 7 days; select: id }
}
#(materialize)
query: recent_q is ev -> { where: ts > now - 7 days; select: id }
`;

const packages = tempBuildPlanPackages();
let restore: (() => void) | undefined;
beforeEach(() => {
   restore = installSettings({ env: {} }).restore;
});
afterEach(async () => {
   restore?.();
   await packages.cleanup();
});

describe("a view or query stored as of its build", () => {
   it(
      "wording (as-of-build): is warned about in the spelling its author wrote",
      async () => {
         const connection = new DuckDBConnection("duckdb", ":memory:");
         const connections = new FixedConnectionMap(
            new Map([[connection.name, connection]]),
            connection.name,
         );
         const malloyConfig = new MalloyConfig({ connections: {} });
         malloyConfig.wrapConnections(() => connections);
         const pkg = await packages.create(
            { "m.malloy": MODEL },
            {
               getMalloyConfig: () => malloyConfig,
               getMalloyConnection: async () => connection,
            },
         );
         const compiled = await compilePackageBuildPlan(pkg);
         const outcome = derivePackagePlan(compiled, null);
         const warnings = asOfBuildWarnings(
            outcome.asOfBuild ?? {},
            compiled.persistedViews ?? {},
         );
         const by = Object.fromEntries(warnings.map((w) => [w.subject, w]));
         expect(Object.keys(by).sort()).toEqual([
            "recent_q",
            "viewed -> recent_m",
            "viewed -> recent_p",
         ]);
         for (const subject of ["recent_q", "viewed -> recent_m"]) {
            expect(by[subject].code).toBe("materialize-reads-current-time");
            expect(by[subject].message).toStartWith("#(materialize) on ");
         }
         expect(by["viewed -> recent_p"].code).toBe(
            "persist-reads-current-time",
         );
      },
      { timeout: 60000 },
   );
});
