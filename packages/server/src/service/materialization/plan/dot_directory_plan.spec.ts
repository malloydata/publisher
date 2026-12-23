// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file under a dot-directory of the package is in no model list
 * (`listPackageTree`), so a stored source declared there is not planned: a
 * model that reaches one gets a `materialize-not-built` warning, the source
 * is answered live, and nothing chains on its table (an extension or
 * downstream over it is refused). Each case is planned both ways a package
 * is: per-model parts merged in model order (the load worker), and one set
 * of parts every model is collected into (a run's plan on the main thread).
 */

import {
   storedAddressFor,
   withStoredAddress,
} from "../../../test_helpers/text_address_packages";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
   mergeBuildPlanParts,
   type BuildPlanParts,
} from "./build_plan";
import { newCrossFileCompanions } from "./materialize_compile";
import type { BoundTableContract } from "../domain/plan_input";
import { installSettings } from "../../../test_helpers/settings_env";

const dirs: string[] = [];
const connections: DuckDBConnection[] = [];
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function reader(overlay: ReadonlyMap<string, string>): URLReader {
   return {
      readURL: async (url: URL) =>
         overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
   };
}

type Mode = "per-model parts" | "shared parts";
const MODES: Mode[] = ["per-model parts", "shared parts"];

/** Plan `files` as one package; `models` are its model list, in order. */
async function planPackage(
   files: Record<string, string>,
   models: string[],
   mode: Mode,
   boundTableContract?: BoundTableContract,
): Promise<BuildPlanParts> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dot-directory-plan-"));
   dirs.push(dir);
   for (const [p, text] of Object.entries(files)) {
      fs.mkdirSync(path.dirname(path.join(dir, p)), { recursive: true });
      fs.writeFileSync(path.join(dir, p), text);
   }
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({ env: {} });
   try {
      const base = pathToFileURL(dir + "/");
      const parts = emptyBuildPlanParts();
      const crossFileCompanions = newCrossFileCompanions();
      for (const modelPath of models) {
         const runtime = new Runtime({
            urlReader: reader(new Map()),
            connections: conns,
         });
         const materializer = runtime.loadModel(new URL(modelPath, base), {
            importBaseURL: base,
         });
         const own = mode === "shared parts" ? parts : emptyBuildPlanParts();
         await collectModelBuildPlan(own, {
            modelPath,
            packagePath: dir,
            materializer,
            malloyModel: await materializer.getModel(),
            runtime,
            crossFileCompanions,
            ...(boundTableContract ? { boundTableContract } : {}),
            getRuntime: async (overlay) => ({
               runtime: new Runtime({
                  urlReader: reader(overlay),
                  connections: conns,
               }),
               importBaseURL: base,
            }),
         });
         if (mode === "per-model parts") mergeBuildPlanParts(parts, own);
      }
      return await withStoredAddress(parts, dir);
   } finally {
      restore();
   }
}

/** The planned sources and their edges, by name. */
function outcome(parts: BuildPlanParts) {
   const plan = derivePackagePlan(
      finishBuildPlan(parts, {
         ...storedAddressFor(parts),
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   ).plan;
   const name = (id: string) => id.split("@")[0];
   return {
      planned: Object.values(plan?.sources ?? {})
         .map((s) => s.name)
         .sort(),
      edges: [
         ...new Set(
            (plan?.graphs ?? [])
               .flatMap((g) => g.nodes.flat())
               .flatMap((n) =>
                  (n.dependsOn ?? []).map(
                     (d) => `${name(n.sourceID)}<-${name(d)}`,
                  ),
               ),
         ),
      ].sort(),
   };
}

const SHARED = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
#(materialize) name="dd_a"
source: a is raw -> { group_by: a, b }
#(materialize) name="dd_c"
source: c is a extend { where: a > 0 }
`;

const importing = (dir: string, name: string) =>
   `##! experimental { persistence }
import { ${name} } from "${dir}/base.malloy"
source: s is ${name} extend { measure: n is count() }
`;

/** The refused sources' names and reasons, by name. */
function refusedOf(parts: BuildPlanParts): string[][] {
   const plan = derivePackagePlan(
      finishBuildPlan(parts, {
         ...storedAddressFor(parts),
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         keepIncrementalUnbuildable: true,
      }),
      null,
   ).plan;
   return Object.values(plan?.refusedSources ?? {})
      .map((r) => [r.name, r.reason])
      .sort();
}

/** The `materialize-not-built` warnings, by subject and file. */
function notBuilt(parts: BuildPlanParts): string[][] {
   return parts.annotationFindings
      .filter((f) => f.code === "materialize-not-built")
      .map((f) => [f.subject ?? "", f.model ?? ""])
      .sort();
}

describe("a stored source declared under a dot-directory", () => {
   for (const mode of MODES) {
      for (const dir of [".shared", "..shared"]) {
         it(`is not planned, warns, and is refused under ${dir}/ (${mode})`, async () => {
            const parts = await planPackage(
               {
                  [`${dir}/base.malloy`]: SHARED,
                  "m.malloy": importing(dir, "c"),
               },
               ["m.malloy"],
               mode,
            );
            expect(outcome(parts)).toEqual({ planned: [], edges: [] });
            expect(notBuilt(parts)).toEqual([
               ["a", `${dir}/base.malloy`],
               ["c", `${dir}/base.malloy`],
            ]);
            const message = parts.annotationFindings.find(
               (f) => f.subject === "a" && f.code === "materialize-not-built",
            )?.message;
            expect(message).toContain("under a dot-directory");
            expect(message).toContain("served live");
            // A host that reads only the build plan sees each refusal too.
            expect(refusedOf(parts)).toEqual([
               ["a", "dot_directory"],
               ["c", "dot_directory"],
            ]);
         });
      }

      it(`refuses an extension over it: nothing chains on an unbuilt table (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": `##! experimental { persistence }
import { a } from ".shared/base.malloy"
#(materialize) name="dd_x"
source: x is a extend { where: b > 0 }
`,
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({ planned: [], edges: [] });
         expect(refusedOf(parts)).toEqual([
            ["a", "dot_directory"],
            ["x", "upstream_table_unusable"],
         ]);
      });

      it(`refuses a persisted view over it (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": `##! experimental { persistence }
import { a } from ".shared/base.malloy"
source: s is a extend {
  #(materialize) name="dd_v"
  view: v is { group_by: a; aggregate: n is count() }
}
`,
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({ planned: [], edges: [] });
         expect(refusedOf(parts)).toEqual([
            ["a", "dot_directory"],
            ["s__v__view", "upstream_table_unusable"],
         ]);
      });

      it(`builds a query over it from the warehouse, never over its table (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": `##! experimental { persistence }
import { a } from ".shared/base.malloy"
#(materialize) name="dd_q"
source: q is a -> { aggregate: n is count() }
`,
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({ planned: ["q"], edges: [] });
      });
   }
});

// Not planned is not unchecked: a dot-directory file's lines are validated
// as a model's own are, so a malformed one fails the load.
describe("the lines of a reached dot-directory source, validated though not planned", () => {
   for (const mode of MODES) {
      it(`refuses one carrying both #(materialize) and #@ persist, materialize-invalid (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="dm_both"
#@ persist
source: both is raw -> { select: a }
`,
               "m.malloy": importing(".shared", "both"),
            },
            ["m.malloy"],
            mode,
         );
         expect(
            parts.annotationFindings.map((f) => [f.code, f.subject, f.outcome]),
         ).toEqual([["materialize-invalid", "both", "malformed"]]);
      });

      it(`refuses a keyed #@ persist line, persist-retired (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#@ persist name="dk_a"
source: a is raw -> { select: a }
`,
               "m.malloy": importing(".shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(
            parts.annotationFindings
               .filter((f) => f.outcome === "malformed")
               .map((f) => [f.code, f.subject, f.model]),
         ).toEqual([["persist-retired", "a", ".shared/base.malloy"]]);
      });

      it(`reports a reached source's #@ line that does not parse (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
#(materialize) name="dd_m0"
source: m0 is raw -> { group_by: a, b }
#@ refresh="incremental
source: mid is m0 extend { dimension: a2 is a + 1 }
`,
               "m.malloy": importing(".shared", "mid"),
            },
            ["m.malloy"],
            mode,
         );
         expect(
            parts.annotationFindings
               .filter((f) => f.code === "persist-unparseable")
               .map((f) => f.model),
         ).toEqual([".shared/base.malloy"]);
      });

      it(`keeps a typed query_metadata value malformed (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".lib/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="tq_a" query_metadata.note=7
source: a is raw -> { select: a }
`,
               "m.malloy": importing(".lib", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(
            parts.annotationFindings
               .filter((f) => f.outcome === "malformed")
               .map((f) => [f.subject, f.model]),
         ).toEqual([["a", ".lib/base.malloy"]]);
      });
   }
});

describe("a dot-directory source with an incremental declaration missing its watermark", () => {
   for (const mode of MODES) {
      it(`is malformed, materialize-invalid, though not planned (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="di_a" refresh="incremental"
source: a is raw -> { select: a }
`,
               "m.malloy": importing(".shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(
            parts.annotationFindings.map((f) => [f.code, f.subject, f.outcome]),
         ).toEqual([["materialize-invalid", "a", "malformed"]]);
      });
   }
});

// `a` is stored in a model's own file; `e`, in a dot-directory file, is
// served through `a`'s table and writes a tighter window, which the
// freshness checks fail the load on (freshness v1); it never folds into
// that table.
describe("a dot-directory reader served through a stored table", () => {
   for (const mode of MODES) {
      it(`records its own keys for the freshness checks, and leaves that table's (${mode})`, async () => {
         const parts = await planPackage(
            {
               "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="df_a" freshness.window="24h"
source: a is raw -> { select: a }
`,
               ".shared/b.malloy": `##! experimental { persistence }
import { a } from "../a.malloy"
#@ freshness.window="1h"
source: e is a extend { dimension: a2 is a + 1 }
`,
               "m.malloy": `##! experimental { persistence }
import { e } from ".shared/b.malloy"
query: qe is e -> { aggregate: n is count() }
`,
            },
            ["a.malloy", "m.malloy"],
            mode,
         );
         const derived = derivePackagePlan(
            finishBuildPlan(parts, {
               ...storedAddressFor(parts),
               connectionDigests: { duckdb: "digest" },
               connections: new Map(),
               versionScoped: false,
               keepIncrementalUnbuildable: true,
            }),
            null,
         );
         expect(
            Object.values(derived.plan?.sources ?? {}).map((s) => [
               s.name,
               s.freshness,
            ]),
         ).toEqual([["a", { window: "24h" }]]);
         // Reported by the freshness checks (freshness-key-on-follower).
         expect(derived.freshnessFacts?.extensions).toEqual([
            expect.objectContaining({
               name: "e",
               table: "a",
               keys: ['freshness.window="1h"'],
            }),
         ]);
      });
   }
});

// `orders` is stored under a dot-directory; `b.malloy` refines it, and `m`
// reaches it only through `b`. It has no table, so nothing over it is built
// as if it had one: the downstream is refused, never built by recomputing it.
describe("a downstream over a dot-directory base reached through another file", () => {
   const FILES = (m: string) => ({
      ".shared/a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#(materialize) name="dd_orders"
source: orders is raw -> { select: cat, amt }
`,
      "b.malloy": `##! experimental { persistence }
import { orders } from ".shared/a.malloy"
source: ord2 is orders extend { dimension: c2 is cat }
`,
      "m.malloy": m,
   });
   for (const mode of MODES) {
      it(`refuses a persisted view (${mode})`, async () => {
         const parts = await planPackage(
            FILES(`##! experimental { persistence }
import { ord2 } from "b.malloy"
source: ord3 is ord2 extend {
  #(materialize) name="dd_v"
  view: v is { group_by: cat; aggregate: t is amt.sum() }
}
`),
            ["b.malloy", "m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual([]);
         expect(refusedOf(parts)).toEqual([
            ["ord3__v__view", "upstream_table_unusable"],
            ["orders", "dot_directory"],
         ]);
      });

      it(`refuses a persisted view three files from the base (${mode})`, async () => {
         // .shared/a.malloy -> b -> c -> m: the view is on ord3, over c's ord2b.
         const parts = await planPackage(
            {
               ...FILES(`##! experimental { persistence }
import { ord2b } from "c.malloy"
source: ord3 is ord2b extend {
  #(materialize) name="dd_v3"
  view: v is { group_by: cat; aggregate: t is amt.sum() }
}
`),
               "c.malloy": `##! experimental { persistence }
import { ord2 } from "b.malloy"
source: ord2b is ord2 extend { dimension: c3 is c2 }
`,
            },
            ["b.malloy", "c.malloy", "m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual([]);
         expect(refusedOf(parts)).toEqual([
            ["ord3__v__view", "upstream_table_unusable"],
            ["orders", "dot_directory"],
         ]);
      });

      it(`refuses a persisted view over a #@ persist base (${mode})`, async () => {
         const parts = await planPackage(
            {
               ...FILES(`##! experimental { persistence }
import { ord2 } from "b.malloy"
source: ord3 is ord2 extend {
  #(materialize) name="dd_vp"
  view: v is { group_by: cat; aggregate: t is amt.sum() }
}
`),
               ".shared/a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#@ persist
source: orders is raw -> { select: cat, amt }
`,
            },
            ["b.malloy", "m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual([]);
         expect(refusedOf(parts)).toEqual([
            ["ord3__v__view", "upstream_table_unusable"],
            ["orders", "dot_directory"],
         ]);
      });

      it(`refuses an extension table (${mode})`, async () => {
         const parts = await planPackage(
            FILES(`##! experimental { persistence }
import { ord2 } from "b.malloy"
#(materialize) name="dd_x"
source: x is ord2 extend { where: amt > 0 }
`),
            ["b.malloy", "m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual([]);
         expect(refusedOf(parts)).toEqual([
            ["orders", "dot_directory"],
            ["x", "upstream_table_unusable"],
         ]);
      });
   }
});
