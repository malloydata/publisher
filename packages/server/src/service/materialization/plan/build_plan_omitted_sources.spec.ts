// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `BuildPlan.omittedSources`: every path that leaves a source out of the
 * build plan because planning it FAILED reports it, by sourceID and a code,
 * so a host never reads a planner failure as the source leaving the plan.
 * Each companion case plans the same file twice, once with a working runtime
 * factory and once with one that fails, and checks the omission names
 * exactly the sources the working plan held.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type ConnectionBuild,
   type PersistSource,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   collectModelBuildPlan,
   deriveBuildPlan as wirePlanOf,
   derivePackagePlan,
   finishBuildPlan,
   emptyBuildPlanParts,
   type BuildPlanParts,
} from "./build_plan";
import { planAddresses, plannedSources } from "./addressing";
import { finalizeOmissions, omittedFromFile } from "../domain/omitted_sources";
import { ROLLUP_COMPANION_SUFFIX } from "../text/read_text";
import { companionFailureWarnings } from "../package_warnings";
import type { BuildPlan } from "../domain/types";
import {
   PackageMaterialization,
   type PackageMaterializationOwner,
} from "../package_materialization";
import type { TablePlan } from "../domain/table_plans";
import {
   fakeSource,
   materializePlansIn,
   persistTables,
   rollupPlansIn,
   sourcesIn,
} from "../../../test_helpers/materialization_test_fixtures";
import { installSettings } from "../../../test_helpers/settings_env";
import { parseSourceID } from "../../source_identity";

/** {@link wirePlanOf} over a hand-made plan, its addresses computed. */
function deriveBuildPlan(
   plan: Omit<Parameters<typeof wirePlanOf>[0], "addresses">,
   ...rest: Parameters<typeof wirePlanOf> extends [unknown, ...infer R]
      ? R
      : never
): ReturnType<typeof wirePlanOf> {
   return wirePlanOf({ ...plan, addresses: planAddresses(plan) }, ...rest);
}

const duckdb = new DuckDBConnection("duckdb", ":memory:");
const connections = new FixedConnectionMap(
   new Map([["duckdb", duckdb]]),
   "duckdb",
);
afterAll(() => duckdb.close());

function reader(overlay: ReadonlyMap<string, string>): URLReader {
   return {
      readURL: async (url: URL) => {
         const hit = overlay.get(url.href);
         if (hit !== undefined) return hit;
         return fs.readFileSync(url, "utf8");
      },
   };
}

/**
 * Plan one model file. `companionsFail`: the factory every generated
 * companion compiles through throws, as a companion
 * whose generated text does not compile would. `"unreadable"`: the factory
 * works, but the files it reads with no overlay cannot be read, so a `#@`
 * line of the author's file cannot be set aside. `"overlay"`: the author's
 * files read, and only a compile with generated text in it fails.
 * `"garbled"`: every generated rollup companion has a line appended that
 * does not compile, so Malloy itself reports the failure.
 */
async function plan(
   text: string,
   env: Record<string, string>,
   companionsFail: boolean | "unreadable" | "overlay" | "garbled",
): Promise<{
   parts: BuildPlanParts;
   /** The package directory, spelled as a file URL's path. */
   dir: string;
}> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "omitted-sources-"));
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const { restore } = installSettings({ env });
   try {
      const base = pathToFileURL(dir + "/");
      const runtime = new Runtime({
         urlReader: reader(new Map()),
         connections,
      });
      const materializer = runtime.loadModel(new URL("m.malloy", base), {
         importBaseURL: base,
      });
      const parts = emptyBuildPlanParts();
      await collectModelBuildPlan(parts, {
         modelPath: "m.malloy",
         packagePath: dir,
         materializer,
         malloyModel: await materializer.getModel(),
         runtime,
         getRuntime: async (overlay) => {
            if (companionsFail === "unreadable" && overlay.size === 0) {
               return {
                  runtime: new Runtime({
                     urlReader: {
                        readURL: async () => {
                           throw new Error("unreadable");
                        },
                     },
                     connections,
                  }),
                  importBaseURL: base,
               };
            }
            if (
               companionsFail === true ||
               (companionsFail === "overlay" && overlay.size > 0)
            ) {
               throw new Error(
                  "generated companion did not compile: SELECT 'secret-value'",
               );
            }
            const garbled =
               companionsFail === "garbled"
                  ? new Map(
                       [...overlay].map(([url, text]) => [
                          url,
                          url.endsWith(ROLLUP_COMPANION_SUFFIX)
                             ? `${text}\nsource: garbled is no_such_source\n`
                             : text,
                       ]),
                    )
                  : overlay;
            return {
               runtime: new Runtime({
                  urlReader: reader(garbled),
                  connections,
               }),
               importBaseURL: base,
            };
         },
      });
      // As the package appears inside a source ID's file URL, so a test can
      // replace it: on Windows the path is D:\..., the URL /D:/....
      return { parts, dir: pathToFileURL(dir).pathname };
   } finally {
      restore();
   }
}

/** The wire plan a package load would keep from `parts`. */
function wirePlan(parts: BuildPlanParts) {
   return derivePackagePlan(
      finishBuildPlan(parts, {
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   ).plan;
}

/** The package plan a load would keep from `parts`. */
function packagePlan(parts: BuildPlanParts) {
   return derivePackagePlan(
      finishBuildPlan(parts, {
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   );
}

/** The companion-failure warnings a package holding `parts`' plan lists. */
function companionWarnings(parts: BuildPlanParts, dir: string) {
   const derived = packagePlan(parts);
   const materialization = new PackageMaterialization({
      models: () => new Map(),
      packageName: () => "pkg",
      packagePath: () => dir,
   } as unknown as PackageMaterializationOwner);
   materialization.plan.buildPlan = derived.plan;
   materialization.plan.omissionDetails = derived.omissionDetails ?? {};
   return materialization
      .warnings([])
      .filter((w) => w.code === "materialization-companion-failed");
}

const V2_ROLLUP = `source: orders is duckdb.sql("""
  SELECT * FROM (VALUES (10, 'A'), (20, 'B')) AS t(amount, category)
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`;

const V1_ROLLUP = `##! experimental { persistence composite_sources }
source: orders is duckdb.sql("""
  SELECT * FROM (VALUES (10, 'A'), (20, 'B')) AS t(amount, category)
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`;

describe("BuildPlan.omittedSources: companion failures", () => {
   it("a clean plan reports an empty list", async () => {
      const { parts } = await plan(
         `##! experimental.persistence
source: base is duckdb.sql("select 1 as a")
#@ persist
source: p is base -> { group_by: a }
`,
         {},
         false,
      );
      const wire = wirePlan(parts);
      expect(Object.values(wire?.sources ?? {}).map((s) => s.name)).toEqual([
         "p",
      ]);
      expect(wire?.omittedSources).toEqual([]);
      expect(wire?.omittedFiles).toEqual([]);
   });

   it("a rollup companion that fails reports the v1 rollups as rollup_companion_failed", async () => {
      const env = {};
      const good = await plan(V1_ROLLUP, env, false);
      const planned = Object.keys(rollupPlansIn(good.parts)).map((id) =>
         id.replace(good.dir, "<pkg>"),
      );
      expect(planned).toHaveLength(1);
      expect(planned[0]).toMatch(/__rollup__.*@file:.*\.preaggregate\.malloy$/);

      const bad = await plan(V1_ROLLUP, env, true);
      expect(
         wirePlan(bad.parts)?.omittedSources?.map((o) => ({
            ...o,
            sourceID: o.sourceID.replace(bad.dir, "<pkg>"),
         })),
      ).toEqual(
         planned.map((sourceID) => ({
            sourceID,
            reason: "rollup_companion_failed",
         })),
      );
   });

   it("a rollup companion whose author file cannot be set aside reports its rollups as rollup_companion_blanking_failed", async () => {
      // A `#@ persist` line is what the companion must set aside.
      const text = `${V1_ROLLUP}
#@ persist
source: by_category is orders -> { group_by: category }
`;
      const env = {};
      const good = await plan(text, env, false);
      const planned = Object.keys(rollupPlansIn(good.parts)).map((id) =>
         id.replace(good.dir, "<pkg>"),
      );
      expect(planned).toHaveLength(1);
      const bad = await plan(text, env, "unreadable");
      // The #@ persist companion is an overlay of the same author file, so
      // it cannot be written either: its source is omitted under its own code.
      expect(
         wirePlan(bad.parts)?.omittedSources?.map((o) => ({
            ...o,
            sourceID: o.sourceID.replace(bad.dir, "<pkg>"),
         })),
      ).toEqual([
         {
            sourceID: "by_category@file://<pkg>/m.malloy",
            reason: "persist_companion_failed",
         },
         ...planned.map((sourceID) => ({
            sourceID,
            reason: "rollup_companion_blanking_failed",
         })),
      ]);
   });

   it("a #@ persist companion that fails reports the file's #@ persist sources as persist_companion_failed", async () => {
      const text = `source: base is duckdb.sql("select 1 as a, 'x' as b")
#@ persist
source: p is base extend { measure: n is count() } -> { group_by: a, b; aggregate: n }
`;
      const env = {};
      const good = await plan(text, env, false);
      const planned = Object.keys(sourcesIn(good.parts)).map((id) =>
         id.replace(good.dir, "<pkg>"),
      );
      expect(planned).toHaveLength(1);

      // The companion's text unreadable, or the companion not compiling.
      for (const fails of [true, "overlay"] as const) {
         const bad = await plan(text, env, fails);
         expect(Object.keys(sourcesIn(bad.parts))).toEqual([]);
         expect(
            wirePlan(bad.parts)?.omittedSources?.map((o) => ({
               ...o,
               sourceID: o.sourceID.replace(bad.dir, "<pkg>"),
            })),
         ).toEqual(
            planned.map((sourceID) => ({
               sourceID,
               reason: "persist_companion_failed",
            })),
         );
      }
   });

   it("a #(materialize) companion that fails reports its sources as materialize_companion_failed", async () => {
      const text = `#(materialize) name="plain_t"
source: plain is duckdb.sql("select 1 as a") extend {
  measure: n is count()
}
`;
      const env = {};
      const good = await plan(text, env, false);
      const planned = Object.keys(materializePlansIn(good.parts)).map((id) =>
         id.replace(good.dir, "<pkg>"),
      );
      expect(planned).toHaveLength(1);

      const bad = await plan(text, env, true);
      expect(
         wirePlan(bad.parts)?.omittedSources?.map((o) => ({
            ...o,
            sourceID: o.sourceID.replace(bad.dir, "<pkg>"),
         })),
      ).toEqual(
         planned.map((sourceID) => ({
            sourceID,
            reason: "materialize_companion_failed",
         })),
      );
   });

   it("a persisted-view companion that fails reports its views as persisted_view_companion_failed", async () => {
      const text = `source: ops is duckdb.sql("select 1 as id, 'aa' as carrier") extend {
  measure: n is count()
  #(materialize) name="ops_by_carrier"
  view: by_carrier is { group_by: carrier; aggregate: n }
}
`;
      const env = {};
      const good = await plan(text, env, false);
      const planned = Object.keys(sourcesIn(good.parts))
         .filter((id) => id.includes("__view@"))
         .map((id) => id.replace(good.dir, "<pkg>"));
      expect(planned).toHaveLength(1);

      const bad = await plan(text, env, true);
      expect(
         wirePlan(bad.parts)?.omittedSources?.map((o) => ({
            ...o,
            sourceID: o.sourceID.replace(bad.dir, "<pkg>"),
         })),
      ).toEqual(
         planned.map((sourceID) => ({
            sourceID,
            reason: "persisted_view_companion_failed",
         })),
      );
   });
});

describe("a companion that fails is a package warning, not a log line only", () => {
   it("names the source a query names and the compiler's own reason", async () => {
      const bad = await plan(V2_ROLLUP, {}, "garbled");
      const omitted = packagePlan(bad.parts).plan?.omittedSources ?? [];
      expect(omitted.map((o) => o.reason)).toEqual(["rollup_companion_failed"]);
      const warnings = companionWarnings(bad.parts, bad.dir);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toMatchObject({
         model: "m.malloy",
         subject: "orders",
         code: "materialization-companion-failed",
         reason: "rollup_companion_failed",
         severity: "warn",
      });
      const message = warnings[0]?.message ?? "";
      expect(message).toContain(
         parseSourceID(omitted[0]?.sourceID)?.name as string,
      );
      expect(message).toContain("no_such_source");
      // Never the server's paths.
      expect(message).not.toContain(bad.dir);
   });

   it("warns of every *_companion_failed omission, with no thrown error's own text", async () => {
      // Each companion kind failing on a plain Error, whose message quotes a
      // value: the warning names each source left out, never that text.
      const cases = [
         [V1_ROLLUP, "rollup_companion_failed"],
         [
            `#(materialize) name="plain_t"
source: plain is duckdb.sql("select 1 as a") extend {
  measure: n is count()
}
`,
            "materialize_companion_failed",
         ],
         [
            `source: ops is duckdb.sql("select 1 as id, 'aa' as carrier") extend {
  measure: n is count()
  #(materialize) name="ops_by_carrier"
  view: by_carrier is { group_by: carrier; aggregate: n }
}
`,
            "persisted_view_companion_failed",
         ],
         [
            `source: base is duckdb.sql("select 1 as a, 'x' as b")
#@ persist
source: p is base extend { measure: n is count() } -> { group_by: a, b; aggregate: n }
`,
            "persist_companion_failed",
         ],
      ] as const;
      for (const [text, reason] of cases) {
         const bad = await plan(text, {}, true);
         const omitted = packagePlan(bad.parts).plan?.omittedSources ?? [];
         expect(omitted.map((o) => o.reason)).toEqual([reason]);
         const warnings = companionWarnings(bad.parts, bad.dir);
         expect(warnings.map((w) => w.reason)).toEqual([reason]);
         expect(warnings[0]?.message).toContain(
            parseSourceID(omitted[0]?.sourceID)?.name as string,
         );
         expect(warnings[0]?.message).not.toContain("secret-value");
         expect(warnings[0]?.message).not.toContain(bad.dir);
      }
   });
});

describe("companionFailureWarnings: the model a warning names", () => {
   it("strips only the companion's own suffix, never an earlier `.malloy.`", () => {
      const pkg = path.join(os.tmpdir(), "pkg");
      const file = pathToFileURL(
         path.join(
            pkg,
            "archive.malloy.models",
            "m.malloy.preaggregate.malloy",
         ),
      ).href;
      const plan = {
         omittedSources: [],
         omittedFiles: [{ file, reason: "rollup_companion_failed" }],
      } as unknown as BuildPlan;
      const warnings = companionFailureWarnings(plan, {}, pkg);
      expect(warnings.map((w) => w.model)).toEqual([
         "archive.malloy.models/m.malloy",
      ]);
      expect(warnings[0]?.message).toContain(
         "`archive.malloy.models/m.malloy`",
      );
   });
});

describe("BuildPlan.omittedSources: a #@ line that does not parse", () => {
   // A `#@` line that does not parse is an invalid annotation: a malformed
   // `persist-unparseable` finding that fails the load and names its source,
   // not an omission (`persist_annotation_unparseable` is no longer produced).
   const BROKEN = `source: base is duckdb.sql("select 1 as a")
#@ persist name="unterminated
source: p is base -> { group_by: a }
#@ persist
source: q is base -> { group_by: a }
`;
   for (const [file, text] of [
      ["a flagged file", `##! experimental.persistence\n${BROKEN}`],
      ["an unflagged file", BROKEN],
   ] as const) {
      it(`${file}: reports the line as persist-unparseable, malformed, and omits nothing`, async () => {
         const { parts } = await plan(text, {}, false);
         const wire = wirePlan(parts);
         expect(Object.values(wire?.sources ?? {}).map((s) => s.name)).toEqual([
            "q",
         ]);
         expect(wire?.omittedSources).toEqual([]);
         // Located at its line; a line that does not parse claims no table, so
         // the finding names no source.
         expect(
            parts.annotationFindings
               .filter((f) => f.code === "persist-unparseable")
               .map((f) => f.outcome),
         ).toEqual(["malformed"]);
      });
   }

   it("a source another #@ line of which parses is planned, not omitted", async () => {
      const { parts } = await plan(
         `##! experimental.persistence
source: base is duckdb.sql("select 1 as a")
#@ persist
#@ refresh="unterminated
source: p is base -> { group_by: a }
`,
         {},
         false,
      );
      const wire = wirePlan(parts);
      expect(Object.values(wire?.sources ?? {}).map((s) => s.name)).toEqual([
         "p",
      ]);
      expect(wire?.omittedSources).toEqual([]);
   });
});

describe("BuildPlan.omittedSources: projection failures", () => {
   /** A copy of `like` that getBuildTargets reported unbuildable. */
   function unkeyableLike(like: PersistSource, name: string): PersistSource {
      const source = { ...like, name, sourceID: name } as PersistSource;
      plannedSources({
         connections: [] as ConnectionBuild[],
         unbuildable: [
            {
               source,
               problem: { message: "given TENANT has no value" },
            },
         ] as never,
      });
      return source;
   }

   it("reports an unkeyable source, a never-planned source and a gate that errors, each by its code and never its message", () => {
      const ok = fakeSource({ name: "ok", sourceEntityId: "e-ok" });
      const unkeyable = unkeyableLike(ok, "unkeyable");
      // Not from plannedSources at all: addressing throws.
      const stray = {
         ...ok,
         name: "stray",
         sourceID: "stray",
      } as PersistSource;
      // A rollup whose gate cannot be read: the gate fails with an error,
      // not a refusal.
      const broken = fakeSource({ name: "broken", sourceEntityId: "e-broken" });
      const brokenRollup = {
         variant: true,
         get baseGated(): boolean {
            throw new Error("SELECT 'secret-value' FROM t");
         },
      };
      const sources = { ok, unkeyable, stray, broken };
      const tables: Record<string, TablePlan> = {
         ...persistTables(sources),
         broken: {
            kind: "rollup",
            source: broken,
            rollup: brokenRollup as never,
         },
      };
      const wire = deriveBuildPlan(
         {
            builds: [
               {
                  connectionName: "duckdb",
                  order: Object.keys(sources),
                  dependsOn: {},
               },
            ],
            tables,
            connectionDigests: { duckdb: "digest" },
         },
         null,
      );
      expect(Object.keys(wire.sources)).toEqual(["ok"]);
      expect(wire.omittedSources).toEqual([
         { sourceID: "broken", reason: "eligibility_check_failed" },
         { sourceID: "stray", reason: "projection_failed" },
         { sourceID: "unkeyable", reason: "unkeyable" },
      ]);
      expect(JSON.stringify(wire.omittedSources)).not.toContain("secret");
   });

   it("drops a recorded omission the plan did list, keeps the first reason per sourceID, and sorts", () => {
      const ok = fakeSource({ name: "ok2", sourceEntityId: "e-ok2" });
      const wire = deriveBuildPlan(
         {
            builds: [
               { connectionName: "duckdb", order: ["ok2"], dependsOn: {} },
            ],
            tables: persistTables({ ok2: ok }),
            connectionDigests: { duckdb: "digest" },
            omittedSources: [
               { sourceID: "z@f", reason: "rollup_companion_failed" },
               // Another model's walk planned it: not omitted.
               { sourceID: "ok2", reason: "persist_companion_failed" },
               { sourceID: "a@f", reason: "materialize_companion_failed" },
               { sourceID: "z@f", reason: "projection_failed" },
            ],
         },
         null,
      );
      expect(wire.omittedSources).toEqual([
         { sourceID: "a@f", reason: "materialize_companion_failed" },
         { sourceID: "z@f", reason: "rollup_companion_failed" },
      ]);
   });

   it("reports a companion whose planner failed before naming its sources as an omitted file, never an in-band sourceID", () => {
      expect(
         omittedFromFile(
            "file:///p/m.malloy.preaggregate.malloy",
            undefined,
            "rollup_companion_failed",
         ),
      ).toEqual([
         {
            file: "file:///p/m.malloy.preaggregate.malloy",
            reason: "rollup_companion_failed",
         },
      ]);
      // A source may be named `*` (Malloy plans `*@<file>`), so a file
      // written as `*@<file>` would read as, and be dropped beside, it.
      const star = fakeSource({ name: "*", sourceEntityId: "e-star" });
      const wire = deriveBuildPlan(
         {
            builds: [
               { connectionName: "duckdb", order: ["*@f"], dependsOn: {} },
            ],
            tables: persistTables({ "*@f": star }),
            connectionDigests: { duckdb: "digest" },
            omittedSources: [
               { file: "f", reason: "materialize_companion_failed" },
               { file: "f", reason: "projection_failed" },
               { file: "a", reason: "rollup_companion_failed" },
            ],
         },
         null,
      );
      expect(Object.keys(wire.sources)).toEqual(["*@f"]);
      expect(wire.omittedSources).toEqual([]);
      expect(wire.omittedFiles).toEqual([
         { file: "a", reason: "rollup_companion_failed" },
         { file: "f", reason: "materialize_companion_failed" },
      ]);
      expect(finalizeOmissions([], new Set())).toEqual({
         omittedSources: [],
         omittedFiles: [],
      });
   });
});

describe("BuildPlan.omittedSources: every companion kind under every failure", () => {
   /** One model per companion kind, as the cases above write them. */
   const KINDS = {
      rollup: { text: V1_ROLLUP, env: {} },
      persist: {
         text: `source: base is duckdb.sql("select 1 as a, 'x' as b")
#@ persist
source: p is base extend { measure: n is count() } -> { group_by: a, b; aggregate: n }
`,
         env: {},
      },
      materialize: {
         text: `#(materialize) name="plain_t"
source: plain is duckdb.sql("select 1 as a") extend {
  measure: n is count()
}
`,
         env: {},
      },
      persisted_view: {
         text: `source: ops is duckdb.sql("select 1 as id, 'aa' as carrier") extend {
  measure: n is count()
  #(materialize) name="ops_by_carrier"
  view: by_carrier is { group_by: carrier; aggregate: n }
}
`,
         env: {},
      },
   } as const;
   const FAILURES = [true, "overlay", "unreadable"] as const;

   /** What each failure leaves: planned names, then each omission as `id reason`. */
   const EXPECTED: Record<string, { planned: string[]; omitted: string[] }> = {
      "rollup true": {
         planned: [],
         omitted: [
            "orders__rollup__category__4bc36c1b@file://<pkg>/m.malloy.preaggregate.malloy rollup_companion_failed",
         ],
      },
      "rollup overlay": {
         planned: [],
         omitted: [
            "orders__rollup__category__4bc36c1b@file://<pkg>/m.malloy.preaggregate.malloy rollup_companion_failed",
         ],
      },
      // No `#@` line to set aside, so an unreadable author file costs nothing.
      "rollup unreadable": {
         planned: ["orders__rollup__category__4bc36c1b"],
         omitted: [],
      },
      "persist true": {
         planned: [],
         omitted: ["p@file://<pkg>/m.malloy persist_companion_failed"],
      },
      "persist overlay": {
         planned: [],
         omitted: ["p@file://<pkg>/m.malloy persist_companion_failed"],
      },
      "persist unreadable": {
         planned: [],
         omitted: ["p@file://<pkg>/m.malloy persist_companion_failed"],
      },
      "materialize true": {
         planned: [],
         omitted: ["plain@file://<pkg>/m.malloy materialize_companion_failed"],
      },
      "materialize overlay": {
         planned: [],
         omitted: ["plain@file://<pkg>/m.malloy materialize_companion_failed"],
      },
      "materialize unreadable": { planned: ["plain"], omitted: [] },
      "persisted_view true": {
         planned: [],
         omitted: [
            "ops__by_carrier__view@file://<pkg>/m.malloy.persist-view.malloy persisted_view_companion_failed",
         ],
      },
      "persisted_view overlay": {
         planned: [],
         omitted: [
            "ops__by_carrier__view@file://<pkg>/m.malloy.persist-view.malloy persisted_view_companion_failed",
         ],
      },
      "persisted_view unreadable": {
         planned: ["ops__by_carrier__view"],
         omitted: [],
      },
   };

   it("omits exactly these sources, refuses none, and never omits a file", async () => {
      const seen: typeof EXPECTED = {};
      for (const [kind, { text, env }] of Object.entries(KINDS)) {
         for (const fails of FAILURES) {
            const { parts, dir } = await plan(text, env, fails);
            const wire = wirePlan(parts);
            expect(wire?.refusedSources ?? {}).toEqual({});
            expect(wire?.omittedFiles).toEqual([]);
            seen[`${kind} ${fails}`] = {
               planned: Object.values(wire?.sources ?? {}).map((s) => s.name),
               omitted: (wire?.omittedSources ?? []).map(
                  (o) => `${o.sourceID.replace(dir, "<pkg>")} ${o.reason}`,
               ),
            };
         }
      }
      expect(seen).toEqual(EXPECTED);
   });
});
