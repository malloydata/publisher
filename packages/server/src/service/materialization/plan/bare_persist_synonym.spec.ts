// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A positive `#@ persist` on a source is no longer read: bare or keyed, it
 * fails the load as `persist-retired`, its rewrite the `#(materialize)` line
 * carrying the keys its own notes write. Pinned here for the shapes the
 * other refusal pins do not cover: a table-shaped source, one that writes
 * both lines, a block note, and a later line's `-key`.
 *
 * `#@ -persist` stays valid: a source that opts out of a `#(materialize)`
 * base's table, and every source built on it, reads no stored table beyond
 * it. Last, what a downstream of `#(materialize)` sources reads.
 */

import {
   storedAddressFor,
   withStoredAddress,
} from "../../../test_helpers/text_address_packages";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Manifest,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { installSettings } from "../../../test_helpers/settings_env";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";
import { buildSQLOf, compilerBuildId } from "./addressing";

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

/** A package of `m.malloy` alone, over a CSV `t.csv`. */
function packageOf(text: string) {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "persist-retired-"));
   dirs.push(dir);
   fs.writeFileSync(
      path.join(dir, "t.csv"),
      "a,b,ts\n1,x,2001-01-01\n2,y,2100-01-01\n",
   );
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const base = pathToFileURL(dir + "/");
   return { dir, conns, base };
}

/** Plan `text` as `m.malloy` alone, as a package load plans it. */
async function plan(text: string) {
   const { dir, conns, base } = packageOf(text);
   const { restore } = installSettings({ env: {} });
   try {
      const runtime = new Runtime({
         urlReader: reader(new Map()),
         connections: conns,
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
         getRuntime: async (overlay) => ({
            runtime: new Runtime({
               urlReader: reader(overlay),
               connections: conns,
            }),
            importBaseURL: base,
         }),
      });
      await withStoredAddress(parts, dir);
      const packagePlan = derivePackagePlan(
         finishBuildPlan(parts, {
            ...storedAddressFor(parts),
            connectionDigests: { duckdb: "digest" },
            connections: new Map(),
            versionScoped: false,
            keepIncrementalUnbuildable: true,
         }),
         null,
      );
      const wire = packagePlan.plan;
      // The directory differs per package, spelled as a path and, in a
      // sourceID, as a URL (on Windows the two differ).
      const unDir = (text: string) =>
         text
            .split(pathToFileURL(dir).href)
            .join("<DIR>")
            .split(dir)
            .join("<DIR>");
      const local = (o: unknown) =>
         JSON.parse(
            unDir(
               JSON.stringify(o ?? null, (k, v) =>
                  k === "sourceEntityId" || k === "sql" ? undefined : v,
               ),
            ),
         );
      return {
         findings: packagePlan.annotationFindings.map(
            (f) => `${f.code} [${f.outcome}] ${f.subject}`,
         ),
         rewrites: packagePlan.annotationFindings
            .filter((f) => f.code === "persist-retired")
            .map((f) => f.rewrite),
         gate: unDir(runLoadGateText(packagePlan, { versionScoped: false })),
         sources: local(
            Object.values(wire?.sources ?? {}).sort((x, y) =>
               x.name.localeCompare(y.name),
            ),
         ),
         refused: local(Object.values(wire?.refusedSources ?? {})),
         omitted: local(wire?.omittedSources ?? []),
      };
   } finally {
      restore();
   }
}

const FLAGS = "##! experimental { persistence givens parameters }\n";
const T = "source: t is duckdb.table('t.csv')\n";
/** What every keyed `persist-retired` rewrite on a source ends with. */
const REWRITE_TAIL =
   " in place of the `#@ persist` line. A query-shaped source then rebuilds once: the same table name and answers, under a new entity id, and a source whose own `where:` reads no given stores only the rows it admits (docs/materialization-migration.md)";

describe("#@ persist on a source fails the load", () => {
   it("on a table-shaped source, as on any other", async () => {
      const p = await plan(
         `${FLAGS}${T}#@ persist\nsource: s is t extend { where: a > 0 }\n`,
      );
      expect(p.findings).toContain("persist-retired [malformed] s");
      expect(p.gate).toContain("[persist-retired]");
      expect(p.gate).not.toContain("persist-not-materializable");
   });

   it("beside a #(materialize) line on the same source, as materialize-invalid", async () => {
      const p = await plan(
         `${FLAGS}${T}#@ persist\n#(materialize)\nsource: s is t -> { group_by: a }\n`,
      );
      expect(p.findings).toEqual(["materialize-invalid [malformed] s"]);
      expect(p.gate).toContain("also carries its own #@ persist");
      expect(p.sources).toEqual([]);
   });

   it("written as a block note, its rewrite carrying the block's keys", async () => {
      const p = await plan(
         `${FLAGS}${T}#|@\npersist\nname="blk"\n|#\nsource: s is t -> { group_by: a }\n`,
      );
      expect(p.gate).toContain("[persist-retired]");
      expect(p.rewrites).toEqual([
         `write \`#(materialize) name="blk"\`${REWRITE_TAIL}`,
      ]);
   });

   it("leaves a key a later line deletes out of the rewrite", async () => {
      const p = await plan(
         `${FLAGS}${T}#@ persist name="kept" refresh=incremental watermark=ts\n#@ -refresh -watermark\nsource: s is t -> { select: a, ts is ts::timestamp }\n`,
      );
      expect(p.gate).toContain("[persist-retired]");
      expect(p.rewrites).toEqual([
         `write \`#(materialize) name="kept"\`${REWRITE_TAIL}`,
      ]);
   });

   it("in a block note that reads the environment, which is refused for that too", async () => {
      const p = await plan(
         `${FLAGS}${T}#|@\npersist\nname=@env.TABLE_NAME\n|#\nsource: s is t -> { group_by: a }\n`,
      );
      expect(p.gate).toContain("reads the server's environment");
      expect(p.gate).toContain("[persist-retired]");
   });
});

describe("what a downstream of #(materialize) sources reads", () => {
   const packages = planPackages();
   const TWO = `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }
#(materialize) name="pb"
source: pb is raw2 -> { group_by: id, e }
`;

   type Planned = Awaited<ReturnType<typeof packages.plan>>["c"];
   /** The table named like `name`, its upstreams by name, and its edges by name. */
   function downstreamOf(c: Planned, name: RegExp) {
      const nameOf = (id: string) => c.tables[id]?.source.name ?? id;
      const [id, table] = Object.entries(c.tables).find(([, t]) =>
         name.test(t.source.name),
      ) ?? [undefined, undefined];
      const over = (
         table as { overStoredBase?: { upstreamSourceIDs?: string[] } }
      )?.overStoredBase;
      const edges = c.builds.flatMap((b) =>
         id === undefined ? [] : (b.dependsOn[id] ?? []).map(nameOf),
      );
      return {
         planned: table !== undefined,
         upstreams: (over?.upstreamSourceIDs ?? []).map(nameOf).sort(),
         edges: [...new Set(edges)].sort(),
         refused: Object.values(
            derivePackagePlan(c, null).plan?.refusedSources ?? {},
         ).map((r) => `${r.name}: ${r.reason}: ${r.message}`),
      };
   }

   it(`builds a persisted view over a join of two #(materialize) sources over both tables`, async () => {
      const { c } = await packages.plan({
         "m.malloy": `${TWO}source: v is pb extend {
  join_one: pa on pa.id = id
  #(materialize) name="vv"
  view: by_c is { group_by: pa.c, aggregate: n is count() }
}
`,
      });
      expect(downstreamOf(c, /^v__by_c__view$/)).toEqual({
         planned: true,
         upstreams: ["pa", "pb"],
         edges: ["pa", "pb"],
         refused: [],
      });
   });

   it(`builds a rollup over a source joining two #(materialize) sources over both tables`, async () => {
      const { c } = await packages.plan({
         "m.malloy": `${TWO}source: r is pb extend {
  join_one: pa on pa.id = id
  dimension: pc is pa.c
  #(rollup) grain=["e", "pc"]
  measure: n is count()
}
`,
      });
      expect(downstreamOf(c, /^r__rollup__/)).toEqual({
         planned: true,
         upstreams: ["pa", "pb"],
         edges: ["pa", "pb"],
         refused: [],
      });
      // Its grain reads a field of each upstream, and its build reads
      // both stored tables.
      const tableOf = (n: string) =>
         Object.values(c.tables).find((t) => t.source.name === n)!;
      const manifest = new Manifest();
      for (const [n, table] of [
         ["pa", "rt2_pa_table"],
         ["pb", "rt2_pb_table"],
      ] as const) {
         const t = tableOf(n);
         manifest.update(compilerBuildId(t.source), { tableName: table });
      }
      const rollup = Object.values(c.tables).find((t) =>
         /^r__rollup__/.test(t.source.name),
      ) as
         | { overStoredBase?: { source: Parameters<typeof buildSQLOf>[0] } }
         | undefined;
      const sql = buildSQLOf(
         rollup!.overStoredBase!.source,
         manifest.buildManifest,
      );
      expect(sql).toContain("rt2_pa_table");
      expect(sql).toContain("rt2_pb_table");
   });

   it(`builds a rollup over a source joining two #(materialize) sources over the one table it reads`, async () => {
      const { c } = await packages.plan({
         "m.malloy": `${TWO}source: r is pb extend {
  join_one: pa on pa.id = id
  #(rollup) grain=["e"]
  measure: n is count()
}
`,
      });
      expect(downstreamOf(c, /^r__rollup__/)).toEqual({
         planned: true,
         upstreams: ["pb"],
         edges: ["pb"],
         refused: [],
      });
   });

   it(`builds a rollup over a #(materialize) base declared in another file over its table`, async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""")
#(materialize) name="pa"
source: a is raw -> { group_by: id, c }
`,
         "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
source: rolled is a extend {
  #(rollup) grain=["c"]
  measure: n is count()
}
`,
      });
      expect(downstreamOf(c, /^rolled__rollup__/)).toEqual({
         planned: true,
         upstreams: ["a"],
         edges: ["a"],
         refused: [],
      });
   });

   it(`builds a persisted view over a #(materialize) base declared in another file over its table`, async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""")
#(materialize) name="pa"
source: a is raw -> { group_by: id, c }
`,
         "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
source: s is a extend {
  #(materialize) name="sv"
  view: by_c is { group_by: c; aggregate: n is count() }
}
`,
      });
      expect(downstreamOf(c, /^s__by_c__view$/)).toEqual({
         planned: true,
         upstreams: ["a"],
         edges: ["a"],
         refused: [],
      });
   });

   it(`refuses a #(materialize) source the file does not export`, async () => {
      const { c } = await packages.plan({
         "m.malloy": `##! experimental { persistence }
source: t is duckdb.sql("SELECT 1 AS a, 2 AS b")
#(materialize)
source: q is t -> { group_by: a }
#(materialize)
source: r is t -> { group_by: b }
export { r }
`,
      });
      const plan = derivePackagePlan(c, null).plan;
      expect(
         Object.values(plan?.sources ?? {})
            .map((s) => s.name)
            .sort(),
      ).toEqual(["r"]);
      expect(
         Object.values(plan?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
         ]),
      ).toEqual([["q", "generated_build_failed"]]);
   });
});

/**
 * A `#(materialize)` source's text address, pinned: its `name=` and its refresh
 * keys are placement and leave it alone, and its text moves it. Every
 * address moved once at the flip to text addresses; a pin that moves again
 * is a rebuild a release must name.
 */
describe("a #(materialize) source's table address", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b, TIMESTAMP '2026-01-01' AS ts")
`;
   const QUERY = "source: s is raw -> { group_by: a; aggregate: t is b.sum() }";
   const SHAPES: [string, string, string][] = [
      [
         "bare",
         `#(materialize)\n${QUERY}\n`,
         "d614d20b3c9f5507aa7c01e15dc51ca3e6d1036af67eec913b09c1e2a644f945",
      ],
      [
         "keyed",
         `#(materialize) name="s_t"\n${QUERY}\n`,
         "d614d20b3c9f5507aa7c01e15dc51ca3e6d1036af67eec913b09c1e2a644f945",
      ],
      [
         "incremental",
         `#(materialize) name="s_i" refresh="incremental" watermark="ts"\nsource: s is raw -> { group_by: ts; aggregate: t is b.sum() }\n`,
         "bf41c91fb719805754fcafb6e4fd4d42cfa603b61a8f5dc4694118c53cc91f30",
      ],
      [
         "with extend dimensions and measures",
         `#(materialize)\n${QUERY} extend { dimension: a2 is a + 1\n measure: tt is t.sum() }\n`,
         "b1443e761ad652f940ea27887635d74714d6b7cfbc8e867a992d34ff2da57158",
      ],
      [
         "with a given-reading where: in its extend",
         `given: G :: number is 1\n#(materialize)\nsource: s is (raw -> { select: a, b }) extend { where: a = $G }\n`,
         "c4cadca67033ad123d8ba11b903ab6e5e69f548f5e3e7c79fc97ebf2ed2ed477",
      ],
   ];
   for (const [label, model, address] of SHAPES) {
      it(label, async () => {
         const { c } = await packages.plan({ "m.malloy": RAW + model });
         const plan = derivePackagePlan(c, null).plan;
         expect(
            Object.values(plan?.sources ?? {}).map((s) => [
               s.origin,
               s.sourceEntityId,
            ]),
         ).toEqual([["materialize", address]]);
      });
   }
});

/**
 * A `#(materialize)` extension of a base whose `where:` reads a given is
 * refused (`upstream_table_unusable`): one shared table cannot serve every
 * caller's rows. The base builds alone, its `where:` applied at read.
 */
describe("a #(materialize) source whose extension on its build is refused", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b, TIMESTAMP '2026-01-01' AS ts")
given: G :: number is 1
`;
   it("builds the base alone, its where: kept at read", async () => {
      const { c } = await packages.plan({
         "m.malloy":
            RAW +
            `#(materialize) name="p1"\nsource: p is (raw -> { select: a, b }) extend { where: a = $G }\n` +
            `#(materialize) name="p2"\nsource: q is p extend { dimension: c is a + 1 }\n`,
      });
      const pp = derivePackagePlan(c, null);
      expect({
         sources: Object.values(pp.plan?.sources ?? {}).map((s) => [
            s.name,
            s.origin,
            s.sourceEntityId,
         ]),
         refused: Object.values(pp.plan?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
            r.message.includes("whose `where: a = $G` reads a given"),
         ]),
         readTime: Object.values(pp.materializePlans).map((m) => [
            m.sourceName,
            (m.readTimeTerms ?? []).map((t) => `${t.kind}: ${t.code}`),
         ]),
      }).toEqual({
         sources: [
            [
               "p",
               "materialize",
               "c4cadca67033ad123d8ba11b903ab6e5e69f548f5e3e7c79fc97ebf2ed2ed477",
            ],
         ],
         refused: [["q", "upstream_table_unusable", true]],
         readTime: [["p", ["given: a = $G"]]],
      });
   });
});

/**
 * A query over a `#(materialize)` source reads its table: the build depends
 * on it, in the same file or another, unless the parent leaves a
 * current-time bound out of its table.
 */
describe("a query over a stored source", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
`;
   const dependsOf = (c: Parameters<typeof derivePackagePlan>[0]) =>
      Object.fromEntries(
         (c.builds ?? []).flatMap((b) =>
            Object.entries(b.dependsOn).map(([id, deps]) => [
               id.split("@")[0],
               deps.map((d) => d.split("@")[0]),
            ]),
         ),
      );
   it("reads its table", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#(materialize) name="rt_a"
source: a is raw -> { select: cat, amt }
#(materialize) name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
      });
      expect(dependsOf(c).b).toEqual(["a"]);
   });

   it("reads its table in another file", async () => {
      const { c } = await packages.plan({
         "a.malloy": `${RAW}#(materialize) name="rt_a"
source: a is raw -> { select: cat, amt }
`,
         "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
#(materialize) name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
      });
      expect(dependsOf(c).b).toEqual(["a"]);
   });

   // A query over a `#(materialize)` parent reads the parent's build source;
   // its address is its text address, which that read does not move.
   it("pins the address of #(materialize) over #(materialize)", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#(materialize) name="rt_a"
source: a is raw -> { select: cat, amt }
#(materialize) name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
      });
      const plan = derivePackagePlan(c, null).plan;
      expect(
         Object.values(plan?.sources ?? {})
            .map((s) => [s.name, s.sourceEntityId.slice(0, 12)])
            .sort(),
      ).toEqual([
         ["a", "009dfe7d708f"],
         ["b", "a1a2f6fb1580"],
      ]);
   });

   // The parent's table holds rows its current-time bound excludes, which it
   // applies at read; an aggregate over that table keeps no column to apply
   // it to again, so the query builds from the warehouse instead.
   const WINDOWED = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT TIMESTAMP '2001-01-01' AS ts")
#(materialize) name="rt_a"
source: a is raw -> { select: ts } extend { where: ts < now - 1 day }
`;
   it("builds from the warehouse over a parent that leaves a current-time bound out", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${WINDOWED}#(materialize) name="rt_b"
source: b is a -> { aggregate: n is count() }
`,
      });
      expect(dependsOf(c).b).toEqual([]);
   });

   it("builds from the warehouse over such a parent in another file", async () => {
      const { c } = await packages.plan({
         "a.malloy": WINDOWED,
         "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
#(materialize) name="rt_b"
source: b is a -> { aggregate: n is count() }
`,
      });
      expect(dependsOf(c).b).toEqual([]);
   });
});

/**
 * A parent file's companion is shared through the package plan's cache
 * whichever model compiles it first; its text is blanked the same way on
 * both paths, so an extension that inlines another `#(materialize)` source
 * of that file plans alike in either model order.
 */
describe("an extension in another file over two #(materialize) sources of one file", () => {
   const packages = planPackages();
   const P = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, 2 AS v")
#(materialize) name="ca_a"
source: a is raw -> { select: k, v }
#(materialize) name="ca_q"
source: q is raw -> { select: k, w is v + 1 } extend { primary_key: k }
`;
   const C = `##! experimental { persistence }
import { a, q } from "p.malloy"
#(materialize) name="ca_c" inline=["q"]
source: c is a extend { join_one: q with k }
`;
   for (const order of [
      ["p.malloy", "c.malloy"],
      ["c.malloy", "p.malloy"],
   ]) {
      it(`plans the extension with the parent's file compiled first or last (${order.join(", ")})`, async () => {
         const files: Record<string, string> = {};
         for (const f of order) files[f] = f === "p.malloy" ? P : C;
         const { c } = await packages.plan(files);
         const plan = derivePackagePlan(c, null).plan;
         expect(
            Object.values(plan?.sources ?? {})
               .map((s) => s.name)
               .sort(),
         ).toEqual(["a", "c", "q"]);
         expect(Object.values(plan?.refusedSources ?? {})).toEqual([]);
      });
   }
});

/**
 * `#@ -persist` on a source a query reads opts it, and every source built
 * on it, out of the stored table: a query over it recomputes from the
 * warehouse and never reads a `#(materialize)` parent beyond it.
 */
describe("a query over a source that opts out with #@ -persist", () => {
   const packages = planPackages();
   const A = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#(materialize) name="oo_a"
source: a is raw -> { select: cat, amt }
`;
   const dependsOf = (c: Parameters<typeof derivePackagePlan>[0]) =>
      Object.fromEntries(
         (c.builds ?? []).flatMap((b) =>
            Object.entries(b.dependsOn).map(([id, deps]) => [
               id.split("@")[0],
               deps.map((d) => d.split("@")[0]),
            ]),
         ),
      );
   for (const [label, optOut, reads] of [
      ["recomputes from the warehouse with the opt-out", "#@ -persist\n", []],
      ["reads a's table without it", "", ["a"]],
   ] as const) {
      it(`${label} (same file)`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${A}${optOut}source: fresh is a extend { dimension: c2 is cat }
#(materialize) name="oo_n"
source: n is fresh -> { aggregate: k is count() }
`,
         });
         expect(dependsOf(c).n).toEqual([...reads]);
      });

      it(`${label} (another file)`, async () => {
         const { c } = await packages.plan({
            "a.malloy": `${A}${optOut}source: fresh is a extend { dimension: c2 is cat }
`,
            "m.malloy": `##! experimental { persistence }
import { fresh } from "a.malloy"
#(materialize) name="oo_n"
source: n is fresh -> { aggregate: k is count() }
`,
         });
         expect(dependsOf(c).n).toEqual([...reads]);
      });

      it(`${label} (an extension, same file)`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${A}${optOut}source: fresh is a extend { dimension: c2 is cat }
#(materialize) name="oo_x"
source: x is fresh extend { where: amt > 0 }
`,
         });
         expect(dependsOf(c).x).toEqual([...reads]);
      });

      it(`${label} (an extension, another file)`, async () => {
         const { c } = await packages.plan({
            "a.malloy": `${A}${optOut}source: fresh is a extend { dimension: c2 is cat }
`,
            "m.malloy": `##! experimental { persistence }
import { fresh } from "a.malloy"
#(materialize) name="oo_x"
source: x is fresh extend { where: amt > 0 }
`,
         });
         expect(dependsOf(c).x).toEqual([...reads]);
      });

      it(`${label} (past a refused #(materialize) source, another file)`, async () => {
         const { c } = await packages.plan({
            "a.malloy": `${A}${optOut}source: fresh is a extend { dimension: c2 is cat }
#(materialize) name="oo_mid" inline=["j"]
source: mid is fresh extend { join_one: j is raw on j.cat = cat or j.amt = amt }
`,
            "m.malloy": `##! experimental { persistence }
import { mid } from "a.malloy"
#(materialize) name="oo_x"
source: x is mid extend { where: amt > 0 }
`,
         });
         // mid is refused (an inlined join on an `or`), so x walks past it.
         expect(dependsOf(c).x).toEqual([...reads]);
      });

      it(`${label} (a local reader of a base in another file)`, async () => {
         const { c } = await packages.plan({
            "a.malloy": A,
            "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
${optOut}source: fresh is a extend { dimension: c2 is cat }
#(materialize) name="oo_n"
source: n is fresh -> { aggregate: k is count() }
`,
         });
         expect(dependsOf(c).n).toEqual([...reads]);
      });
   }
});

/**
 * A `#(materialize)` query in another file over a `#(materialize)` source, with a
 * dimension of its own computed in its `extend`: that dimension is not a
 * stored column, so the cross-file column check does not count it, and
 * the query still reads the parent's table.
 */
describe("a #(materialize) query in another file with a computed dimension of its own", () => {
   const packages = planPackages();
   it("reads the parent's table", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#(materialize) name="rt_a"
source: a is raw -> { select: cat, amt }
`,
         "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
#(materialize) name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() } extend {
  dimension: doubled is total * 2
}
`,
      });
      const b = Object.values(c.tables).find((t) => t.source.name === "b");
      expect((b?.materialize?.buildsOver?.sourceID ?? "").split("@")[0]).toBe(
         "a",
      );
      expect(
         Object.values(derivePackagePlan(c, null).plan?.refusedSources ?? {}),
      ).toEqual([]);
   });
});

/**
 * A source served through a `#(materialize)` base's table has its own freshness
 * keys recorded for the freshness checks, which fail the load on them
 * (freshness v1), unless a source between them opts out with `#@ -persist`:
 * then it reads no stored table, and is not recorded. Neither changes the
 * base's own window.
 */
describe("freshness served through a #(materialize) base, past an opt-out", () => {
   const packages = planPackages();
   const model = (optOut: string) => `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#(materialize) name="fo_p" freshness.window="24h"
source: p is raw -> { select: a }
${optOut}source: mid is p extend { dimension: a2 is a + 1 }
#@ freshness.window="1h"
source: leaf is mid extend { dimension: a3 is a + 2 }
`;
   for (const [label, optOut, followers] of [
      ["records no follower past the opt-out", "#@ -persist\n", []],
      ["records the reader as a follower without it", "", ["leaf"]],
   ] as const) {
      it(label, async () => {
         const { c } = await packages.plan({ "m.malloy": model(optOut) });
         const derived = derivePackagePlan(c, null);
         const p = Object.values(derived.plan?.sources ?? {}).find(
            (s) => s.name === "p",
         );
         expect(p?.freshness).toMatchObject({ window: "24h" });
         expect(
            (derived.freshnessFacts?.extensions ?? [])
               .filter((e) => e.keys.length > 0)
               .map((e) => e.name),
         ).toEqual([...followers]);
      });
   }
});

/**
 * A persisted view, a persisted named query and a rollup over a source that
 * opts out with `#@ -persist` read no stored base beyond it, as the
 * materialize leg's walk stops there: each builds from the warehouse.
 */
describe("a persisted result over a source that opts out with #@ -persist", () => {
   const packages = planPackages();
   const model = (optOut: string) => `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#(materialize) name="oq_a"
source: a is raw -> { select: cat, amt }
${optOut}source: fresh is a extend {
  dimension: c2 is cat
  #(materialize) name="oq_v"
  view: v is { group_by: cat; aggregate: t is amt.sum() }
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
#(materialize) name="oq_q"
query: q is fresh -> { group_by: cat; aggregate: n is count() }
`;
   const stored = (c: Parameters<typeof derivePackagePlan>[0]) =>
      Object.fromEntries(
         Object.values(c.tables)
            .filter((t) => t.kind === "view" || t.kind === "rollup")
            .map((t) => [
               t.kind === "rollup" ? "rollup" : t.source.name,
               (
                  t as { overStoredBase?: { upstreamSourceIDs?: string[] } }
               ).overStoredBase?.upstreamSourceIDs?.map(
                  (id) => id.split("@")[0],
               ) ?? null,
            ]),
      );
   it("builds each from the warehouse with the opt-out", async () => {
      const { c } = await packages.plan({ "m.malloy": model("#@ -persist\n") });
      expect(stored(c)).toEqual({
         fresh__v__view: null,
         q__query: null,
         rollup: null,
      });
      expect(
         Object.values(derivePackagePlan(c, null).plan?.refusedSources ?? {}),
      ).toEqual([]);
   });
   it("builds each over a's table without it", async () => {
      const { c } = await packages.plan({ "m.malloy": model("") });
      expect(stored(c)).toEqual({
         fresh__v__view: ["a"],
         q__query: ["a"],
         rollup: ["a"],
      });
   });
});
