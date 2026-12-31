// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Issue #2964: a refusal's load warning says whether the refused table may be
// answered live, and says so explicitly when the plan does not know, so a
// consumer never records an unknown as `false`.

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import type { components } from "../../../api";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import type { ExtractReaderStoredSource } from "../domain/plan_input";
import { targetContainerKey } from "../domain/target_containers";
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
import {
   compilePackageBuildPlan,
   computePackageBuildPlan,
} from "./build_plan_compile";
import { collectPlanDiagnostics } from "./plan_diagnostics";
import * as refusedFreshness from "./refused_freshness";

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
async function refusalsOf(...args: Parameters<typeof planOf>) {
   const plan = await planOf(...args);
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

/** The plan of a package whose one model is `model`. */
async function planOf(
   model: string,
   materialization:
      | components["schemas"]["PackageMaterializationConfig"]
      | null = null,
   table = "t",
   extractReaderStored: ExtractReaderStoredSource[] = [],
   catalog: "unread" | "not read" = "unread",
   ports: Parameters<typeof packages.create>[1] = {},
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
         getMaterializationConfig: () => materialization,
         ...ports,
      },
   );
   const duckdb = await pkg.getMalloyConnection("duckdb");
   await duckdb.runSQL(`CREATE OR REPLACE TABLE ${table} AS SELECT 'a' AS cat`);
   // A run does not ask for the containers of its tables; a load does.
   if (ports.readTargetContainers) return computePackageBuildPlan(pkg);
   return derivePackagePlan(
      await compilePackageBuildPlan(pkg),
      materialization,
   );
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

   // Three tables on one measure and grain share one refusal record, so no
   // order of them may drop the disagreement.
   for (const refusing of [0, 1, 2]) {
      it(`is null when three rollup lines at one grain disagree, the one that refuses at ${refusing}`, async () => {
         const lines = ["x.a", "y.b", "z.c"].map(
            (name, i) =>
               `  #(rollup) grain=[cat] name="${name}"${i === refusing ? REFUSE : ""}`,
         );
         expect(
            await refusalsOf(`##! experimental.access_modifiers
source: r is duckdb.table('t') extend {
${lines.join("\n")}
  private measure: n is count()
}
`),
         ).toContainEqual({ reason: "hidden_field", neverLive: null });
      });
   }

   describe("for a rollup over a stored base", () => {
      const over = (base: string, rollup: string, access = "") =>
         `##! experimental.access_modifiers
#(materialize) name="s"${base}
source: s is duckdb.table('t') -> { group_by: cat } extend {
  #(rollup) grain=[cat]${rollup}
  ${access}measure: n is count()
}
`;
      /** Every target schema exists but `nosuch`. */
      const NO_SCHEMA: Parameters<typeof packages.create>[1] = {
         readTargetContainers: async (containers) =>
            Object.fromEntries(
               containers.map((c) => [
                  targetContainerKey(c),
                  c.container === "nosuch"
                     ? { notFound: true }
                     : { found: true },
               ]),
            ),
      };
      const planned = (
         base: string,
         keys: string,
         materialization?: typeof PACKAGE,
      ) =>
         [
            over(base, ` name="nosuch.r"${keys}`),
            materialization ?? null,
            "t",
            [],
            "not read",
            NO_SCHEMA,
         ] satisfies Parameters<typeof planOf>;

      it("is the base's when the rollup is refused after it was planned", async () => {
         const reason = "container_not_found";
         expect(await refusalsOf(...planned(REFUSE, ""))).toEqual([
            { reason, neverLive: true },
         ]);
         expect(await refusalsOf(...planned(LIVE, "", PACKAGE))).toEqual([
            { reason, neverLive: false },
         ]);
      });

      it("leaves the record's freshness, which decides whether its queries are refused", async () => {
         const recordOf = async (...args: Parameters<typeof planOf>) =>
            Object.values((await planOf(...args)).plan!.refusedSources!)[0];
         const refusing = await recordOf(...planned(REFUSE, ""));
         expect(refusing.neverLive).toBe(true);
         expect(refusing.freshness).toBeUndefined();
         const live = await recordOf(...planned(LIVE, "", PACKAGE));
         expect(live.neverLive).toBeUndefined();
         expect(live.freshness).toEqual(PACKAGE.freshness);
      });

      it("is the stored base's through an extension of it, and never the package's", async () => {
         const extended = (keys: string) => `##! experimental.access_modifiers
#(materialize) name="s"${keys}
source: s is duckdb.table('t') -> { group_by: cat }
source: x is s extend {
  #(rollup) grain=[cat]
  private measure: n is count()
}
`;
         const neverLive = async (keys: string, pkg?: typeof PACKAGE) =>
            refusalsOf(extended(keys), pkg ?? null, "t", [], "not read");
         expect(await neverLive(REFUSE)).toEqual([
            { reason: "hidden_field", neverLive: true },
         ]);
         expect(await neverLive(LIVE, PACKAGE)).toEqual([
            { reason: "hidden_field", neverLive: false },
         ]);
         // Its stored base refused in its turn.
         expect(await refusalsOf(extended(REFUSE))).toContainEqual({
            reason: "hidden_field",
            neverLive: true,
         });
      });

      it("is the base's when a joined source's gate refuses it", async () => {
         const locked = (keys: string) => `given: R :: string
#(authorize) $R = 'a'
source: lock is duckdb.table('t') extend { primary_key: cat }
#(materialize) name="s"${keys}
source: s is duckdb.table('t') -> { group_by: cat }
source: x is s extend {
  join_one: lock with cat
  #(rollup) grain=[cat]
  measure: n is count()
}
`;
         const neverLive = (keys: string, pkg?: typeof PACKAGE) =>
            refusalsOf(locked(keys), pkg ?? null, "t", [], "not read");
         expect(await neverLive(REFUSE)).toEqual([
            { reason: "authorize", neverLive: true },
         ]);
         expect(await neverLive(LIVE, PACKAGE)).toEqual([
            { reason: "authorize", neverLive: false },
         ]);
      });

      it("is true when the base is itself refused and held", async () => {
         const found = await refusalsOf(over(REFUSE, "", "private "));
         expect(found).toContainEqual({
            reason: "upstream_unread",
            neverLive: true,
         });
         expect(found).toContainEqual({
            reason: "hidden_field",
            neverLive: true,
         });
      });

      it("is null when the plan left the base out without refusing it", async () => {
         const found = await refusalsOf(
            over(REFUSE, "", "private "),
            null,
            "t",
            [],
            "unread",
            {
               readUpstreamSchemas: async (tables: UpstreamTable[]) =>
                  Object.fromEntries(
                     tables.map((t) => [
                        upstreamTableKey(t),
                        {
                           unread: "catalog_query_failed",
                           brokerRefused: true,
                        } as UpstreamSchemaReading,
                     ]),
                  ),
            },
         );
         expect(found).toEqual([{ reason: "hidden_field", neverLive: null }]);
      });
   });

   it("is null, and reported once, when the declarations cannot be read", async () => {
      const read = spyOn(
         refusedFreshness,
         "refusedDeclarationsOf",
      ).mockImplementation(() => {
         throw new TypeError("boom");
      });
      const found: PlanDiagnostic[] = [];
      try {
         expect(
            await collectPlanDiagnostics(found, () =>
               refusalsOf(REFUSED_BEFORE_PLANNED["a view"](REFUSE)),
            ),
         ).toEqual([{ reason: "reads_given", neverLive: null }]);
      } finally {
         read.mockRestore();
      }
      expect(
         found.filter((d) => d.code === "refused_freshness_unread"),
      ).toEqual([
         {
            code: "refused_freshness_unread",
            level: "warn",
            message:
               "Could not read the freshness of a model file's refused declarations; their warnings say neverLive is not known",
            fields: { modelPath: "m.malloy", code: "TypeError" },
         },
      ]);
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
