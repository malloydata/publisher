// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file under a dot-directory of the package is in no model list
 * (`listPackageTree`), so the stored sources a model reaches in it are
 * planned from that model: only those it reaches, with the parents they
 * build over, never the whole file. Each case is planned both ways a package
 * is: per-model parts merged in model order (the load worker), and one set
 * of parts every model is collected into (a run's plan on the main thread).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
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
import * as probeCompiler from "../../probe_compiler";
import { GeneratedFiles } from "../text/generated_files";
import type { BoundTableContract } from "../domain/plan_input";
import type { ColumnContract } from "../domain/column_contract";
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
      return parts;
   } finally {
      restore();
   }
}

/** The planned sources and their edges, by name. */
function outcome(parts: BuildPlanParts) {
   const plan = derivePackagePlan(
      finishBuildPlan(parts, {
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
#@ persist name="dd_a"
source: a is raw -> { group_by: a, b }
#(materialize) name="dd_c"
source: c is a extend { where: a > 0 }
#@ persist name="dd_u"
source: unrelated is raw -> { group_by: b }
`;

const importing = (dir: string, name: string) =>
   `##! experimental { persistence }
import { ${name} } from "${dir}/base.malloy"
source: s is ${name} extend { measure: n is count() }
`;

describe("a stored source declared under a dot-directory", () => {
   for (const mode of MODES) {
      it(`plans only the sources a model reaches (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": importing(".shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual(["a"]);
      });

      it(`plans the parent an extension it reaches builds over (${mode})`, async () => {
         // One importer, reaching only `c`: `a` is planned because `c` builds
         // over it, not because another model imports it.
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": importing(".shared", "c"),
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({
            planned: ["a", "c"],
            edges: ["c<-a"],
         });
      });

      it(`merges a second importer of the parent without planning it twice (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": importing(".shared", "c"),
               "m2.malloy": importing(".shared", "a"),
            },
            ["m.malloy", "m2.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({
            planned: ["a", "c"],
            edges: ["c<-a"],
         });
         // One set of parts: the second importer adds no second build of
         // a (per-model parts plan each model on its own, so may repeat it).
         if (mode === "shared parts") {
            const builtA = parts.builds.flatMap((b) =>
               b.order.filter((id) => id.split("@")[0] === "a"),
            );
            expect(builtA).toHaveLength(1);
         }
      });

      it(`plans one under a directory whose name starts with two dots (${mode})`, async () => {
         const parts = await planPackage(
            {
               "..shared/base.malloy": SHARED,
               "m.malloy": importing("..shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts).planned).toEqual(["a"]);
      });

      it(`plans the stored side a source it reaches joins, and builds over it (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: regions_raw is duckdb.sql("SELECT 'e' AS code, 'East' AS label")
#(materialize) name="dd_regions"
source: regions is regions_raw extend { primary_key: code }
#(materialize) name="dd_orders" inline=["regions"]
source: orders is duckdb.sql("SELECT 1 AS id, 'e' AS region") extend {
  join_one: regions with region
}
`,
               "m.malloy": importing(".shared", "orders"),
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({
            planned: ["orders", "regions"],
            edges: ["orders<-regions"],
         });
      });
   }
});

const CHAIN = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
#(materialize) name="dd_m0"
source: m0 is raw -> { group_by: a, b }
source: mid is m0 extend { dimension: a2 is a + 1 }
source: mid2 is mid extend { dimension: a3 is a2 + 1 }
#(materialize) name="dd_me"
source: me is mid extend { where: a > 0 }
#(materialize) name="dd_me3"
source: me3 is mid2 extend { where: a > 0 }
`;

// `m0` is stored; `mid` and `mid2` extend it with no table of their own;
// `me` and `me3` are stored extensions one and two unplanned hops above it.
// A model that reaches only the top of the chain still reaches `m0`.
describe("a chain through unplanned extensions under a dot-directory", () => {
   const CASES: [string, { planned: string[]; edges: string[] }][] = [
      ["mid", { planned: ["m0"], edges: [] }],
      ["mid2", { planned: ["m0"], edges: [] }],
      ["me", { planned: ["m0", "me"], edges: ["me<-m0"] }],
      ["me3", { planned: ["m0", "me3"], edges: ["me3<-m0"] }],
   ];
   for (const mode of MODES) {
      for (const [name, expected] of CASES) {
         it(`a model reaching ${name} plans m0 (${mode})`, async () => {
            const parts = await planPackage(
               {
                  ".shared/base.malloy": CHAIN,
                  "m.malloy": importing(".shared", name),
               },
               ["m.malloy"],
               mode,
            );
            expect(outcome(parts)).toEqual(expected);
         });
      }
   }
});

describe("an extension over a stored parent under a directory whose name starts with two dots", () => {
   for (const mode of MODES) {
      it(`builds over the parent's table (${mode})`, async () => {
         const parts = await planPackage(
            {
               "..shared/base.malloy": SHARED,
               "m.malloy": `##! experimental { persistence }
import { a } from "..shared/base.malloy"
#(materialize) name="dd_x"
source: x is a extend { where: b > 0 }
`,
            },
            ["m.malloy"],
            mode,
         );
         expect(outcome(parts)).toEqual({
            planned: ["a", "x"],
            edges: ["x<-a"],
         });
      });
   }
});

describe("an extension over a pair-table parent under a dot-directory", () => {
   const PAIR = `##! experimental { persistence }
source: items is duckdb.sql("SELECT 100 AS item_id, 1 AS order_id") extend {
  primary_key: item_id
}
#(materialize) name="dd_orders" inline=["items"]
source: orders is duckdb.sql("SELECT 1 AS id, 5 AS amount") extend {
  primary_key: id
  join_many: items on items.order_id = id
}
#(materialize) name="dd_ext"
source: ext is orders extend { dimension: big is amount > 6 }
`;
   for (const mode of MODES) {
      it(`is planned against the package's bound contract for that parent (${mode})`, async () => {
         // The parent's bound contract records no leaf key check, so the
         // extension waits for the parent's rebuild. Only `orders` has a
         // contract: a lookup by any other ID finds none.
         const parts = await planPackage(
            {
               ".shared/base.malloy": PAIR,
               "m.malloy": importing(".shared", "ext"),
            },
            ["m.malloy"],
            mode,
            (sourceID): ColumnContract | undefined =>
               /^orders@file:.*\/\.shared\/base\.malloy$/.test(sourceID)
                  ? { v: 1, dialect: "duckdb", columns: [] }
                  : undefined,
         );
         const ext = Object.values(parts.tables).find(
            (t) => t.source.name === "ext",
         ) as { unusableUnlessParentRebuilt?: true } | undefined;
         expect(ext?.unusableUnlessParentRebuilt).toBe(true);
      });
   }
});

describe("a scoped dot-directory companion is not shared as the whole file's", () => {
   // m.malloy reaches only `a`, so its companion of .shared/base.malloy is
   // kept to `a`; q.malloy's query over `unrelated` must still find
   // `unrelated`'s table, in either model order.
   const FILES = {
      ".shared/base.malloy": SHARED,
      "m.malloy": importing(".shared", "a"),
      "q.malloy": `##! experimental { persistence }
import { unrelated } from ".shared/base.malloy"
#@ persist name="dd_q"
source: q is unrelated -> { aggregate: n is count() }
`,
   };
   for (const mode of MODES) {
      for (const models of [
         ["m.malloy", "q.malloy"],
         ["q.malloy", "m.malloy"],
      ]) {
         it(`the query over unrelated reads its table (${models.join(", ")}; ${mode})`, async () => {
            const parts = await planPackage(FILES, models, mode);
            expect(outcome(parts).edges).toContain("q<-unrelated");
         });
      }
   }
});

describe("a keyed #@ persist source under a dot-directory", () => {
   for (const mode of MODES) {
      it(`warns deprecated-persist-keys for the reached source only (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": SHARED,
               "m.malloy": importing(".shared", "a"),
            },
            ["m.malloy"],
            mode,
         );
         expect(
            parts.annotationFindings
               .filter((f) => f.code === "deprecated-persist-keys")
               .map((f) => [f.subject, f.model]),
         ).toEqual([["a", ".shared/base.malloy"]]);
      });
   }
});

describe("the #@ line findings of a dot-directory file, by source identity", () => {
   for (const mode of MODES) {
      it(`keeps a reached unannotated source's malformed line (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
#(materialize) name="dd_m0"
source: m0 is raw -> { group_by: a, b }
#@ refresh="incremental
source: mid is m0 extend { dimension: a2 is a + 1 }
#(materialize) name="dd_me"
source: me is mid extend { where: a > 0 }
`,
               "m.malloy": importing(".shared", "me"),
            },
            ["m.malloy"],
            mode,
         );
         expect(parts.annotationFindings.map((f) => [f.code, f.model])).toEqual(
            [["persist-unparseable", ".shared/base.malloy"]],
         );
      });

      it(`leaves out a local source that only shares a name with an imported one (${mode})`, async () => {
         const parts = await planPackage(
            {
               "root.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
#(materialize) name="dd_root_a"
source: a is raw -> { group_by: a, b }
`,
               ".shared/base.malloy": `##! experimental { persistence }
import { external is a } from "../root.malloy"
source: raw2 is duckdb.sql("SELECT 3 AS a")
#@ persist name="dd_local_a"
source: a is raw2 -> { group_by: a }
#(materialize) name="dd_x"
source: x is external extend { where: a > 0 }
`,
               "m.malloy": importing(".shared", "x"),
            },
            ["root.malloy", "m.malloy"],
            mode,
         );
         expect(parts.annotationFindings).toEqual([]);
      });
   }
});

// `e`, served through `a`'s table, writes a tighter window than `a`'s; a
// model that queries through `e` makes it vote that window into `a`'s.
describe("a reached dot-directory source served through a stored one", () => {
   for (const mode of MODES) {
      it(`votes its freshness into that table's (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="df_a" freshness.window="24h"
source: a is raw -> { select: a }
#@ freshness.window="1h"
source: e is a extend { dimension: a2 is a + 1 }
`,
               "m.malloy": `##! experimental { persistence }
import { a, e } from ".shared/base.malloy"
query: qe is e -> { aggregate: n is count() }
`,
            },
            ["m.malloy"],
            mode,
         );
         const plan = derivePackagePlan(
            finishBuildPlan(parts, {
               connectionDigests: { duckdb: "digest" },
               connections: new Map(),
               versionScoped: false,
               keepIncrementalUnbuildable: true,
            }),
            null,
         ).plan;
         expect(
            Object.values(plan?.sources ?? {}).map((s) => [
               s.name,
               s.freshness,
            ]),
         ).toEqual([["a", { window: "1h" }]]);
      });
   }
});

describe("a dot-directory file's companion, kept to the reached sources", () => {
   for (const mode of MODES) {
      it(`probes in its own compile only the sources it plans (${mode})`, async () => {
         const spy = spyOn(probeCompiler, "probeSourceDependence");
         try {
            await planPackage(
               {
                  ".shared/base.malloy": SHARED,
                  "m.malloy": importing(".shared", "a"),
               },
               ["m.malloy"],
               mode,
            );
            // `a` twice: the scoped companion and the file's shared one (the
            // cross-file base lookup compiles the file whole, once per
            // package); the sources the model does not reach, only there.
            expect(spy.mock.calls.map((call) => call[1]).sort()).toEqual([
               "a",
               "a",
               "c",
               "unrelated",
            ]);
         } finally {
            spy.mockRestore();
         }
      });
   }
});

describe("a dot-directory file whose own compile fails", () => {
   for (const mode of MODES) {
      it(`omits the sources the model reaches there, by ID (${mode})`, async () => {
         const original = GeneratedFiles.prototype.compile;
         const spy = spyOn(
            GeneratedFiles.prototype,
            "compile",
         ).mockImplementation(function (this: GeneratedFiles, url, ...rest) {
            if (String(url).endsWith("/.shared/base.malloy")) {
               return Promise.reject(new Error("injected compile failure"));
            }
            return original.call(this, url, ...rest);
         });
         try {
            const parts = await planPackage(
               {
                  ".shared/base.malloy": SHARED,
                  "m.malloy": importing(".shared", "a"),
               },
               ["m.malloy"],
               mode,
            );
            // The full ID, under its declaring file: a host keeps the
            // stored table it names.
            expect(parts.omittedSources).toEqual([
               {
                  sourceID: expect.stringMatching(
                     /^a@file:\/\/.*\/\.shared\/base\.malloy$/,
                  ),
                  reason: "materialize_companion_failed",
               },
            ]);
         } finally {
            spy.mockRestore();
         }
      });
   }
});

describe("a dot-directory reader's freshness vote, whichever model plans its table", () => {
   const FILES = {
      ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="dv_a" freshness.window="24h"
source: a is raw -> { select: a }
#@ freshness.window="1h"
source: e is a extend { dimension: a2 is a + 1 }
`,
      "ma.malloy": importing(".shared", "a"),
      "me.malloy": `##! experimental { persistence }
import { e } from ".shared/base.malloy"
query: qe is e -> { aggregate: n is count() }
`,
   };
   for (const mode of MODES) {
      for (const models of [
         ["ma.malloy", "me.malloy"],
         ["me.malloy", "ma.malloy"],
      ]) {
         it(`folds e's window into a's (${models.join(", ")}; ${mode})`, async () => {
            const parts = await planPackage(FILES, models, mode);
            const plan = derivePackagePlan(
               finishBuildPlan(parts, {
                  connectionDigests: { duckdb: "digest" },
                  connections: new Map(),
                  versionScoped: false,
                  keepIncrementalUnbuildable: true,
               }),
               null,
            ).plan;
            expect(
               Object.values(plan?.sources ?? {}).map((s) => [
                  s.name,
                  s.freshness,
               ]),
            ).toEqual([["a", { window: "1h" }]]);
         });
      }
   }
});

describe("a reached dot-directory reader's malformed #@ line", () => {
   for (const mode of MODES) {
      it(`is reported though the reader owns no table (${mode})`, async () => {
         const parts = await planPackage(
            {
               ".shared/base.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="dr_a"
source: a is raw -> { select: a }
#@ refresh="incremental
source: e is a extend { dimension: a2 is a + 1 }
`,
               "m.malloy": `##! experimental { persistence }
import { a, e } from ".shared/base.malloy"
query: qe is e -> { aggregate: n is count() }
`,
            },
            ["m.malloy"],
            mode,
         );
         expect(parts.annotationFindings.map((f) => [f.code, f.model])).toEqual(
            [["persist-unparseable", ".shared/base.malloy"]],
         );
      });
   }
});

describe("a reached dot-directory source that writes both #(materialize) and #@ persist", () => {
   for (const mode of MODES) {
      it(`is refused materialize-invalid, as in a model's own file (${mode})`, async () => {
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
            parts.annotationFindings.map((f) => [f.code, f.subject]),
         ).toEqual([["materialize-invalid", "both"]]);
      });
   }
});

describe("a reached dot-directory source with a typed query_metadata value", () => {
   for (const mode of MODES) {
      it(`keeps the malformed finding that fails the load (${mode})`, async () => {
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
