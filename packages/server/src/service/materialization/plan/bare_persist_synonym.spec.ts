// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ persist` on a source is a synonym of `#(materialize)`: bare or keyed,
 * its own `#@` notes are read as the one `#(materialize)` line they mean
 * (`materializeNotes`), so the two spellings plan alike, shape by shape:
 * the same plan entry (origin, name, address and SQL), the same refusals and
 * the same load verdict. The keyed form still warns `deprecated-persist-keys`.
 *
 * What changed for a source written with `#@ persist`, pinned here and in
 * the release's migration note:
 *
 *  - looser: a table-shaped source (a filtered pass-through, a table with
 *    added fields, an inline join) builds, where it failed the load as
 *    `persist-not-materializable`;
 *  - stricter: a persisted view or a rollup over a source that joins two
 *    stored sources is refused (`upstream_table_unusable`), where it was
 *    built over both tables.
 */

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
import { modelDefOf } from "../../governance/ir/compiled_model";
import { declaredNotes } from "../../governance/ir/declared_notes";
import { installSettings } from "../../../test_helpers/settings_env";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";
import { materializeNotes, readNotes } from "./declaration";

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
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "d16-synonym-"));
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
      const packagePlan = derivePackagePlan(
         finishBuildPlan(parts, {
            connectionDigests: { duckdb: "digest" },
            connections: new Map(),
            versionScoped: false,
            keepIncrementalUnbuildable: true,
         }),
         null,
      );
      const wire = packagePlan.plan;
      // The directory differs per package; nothing else may.
      const local = (o: unknown) =>
         JSON.parse(
            JSON.stringify(o ?? null)
               .split(dir)
               .join("<DIR>"),
         );
      return {
         findings: packagePlan.annotationFindings
            .filter((f) => f.code !== "deprecated-persist-keys")
            .map((f) => `${f.code} [${f.outcome}] ${f.subject}: ${f.message}`),
         deprecated: packagePlan.annotationFindings
            .filter((f) => f.code === "deprecated-persist-keys")
            .map((f) => f.subject),
         gate: runLoadGateText(packagePlan, { versionScoped: false })
            .split(dir)
            .join("<DIR>"),
         sources: local(Object.values(wire?.sources ?? {})),
         refused: local(Object.values(wire?.refusedSources ?? {})),
         omitted: local(wire?.omittedSources ?? []),
      };
   } finally {
      restore();
   }
}

const FLAGS = "##! experimental { persistence givens parameters }\n";
const T = "source: t is duckdb.table('t.csv')\n";
const G = "given: C :: string is 'x'\n";

/** Each shape, `{A}` standing for the declaration line. */
const SHAPES: [string, string][] = [
   ["a query-shaped source", `${T}{A}\nsource: s is t -> { group_by: a }\n`],
   ["a .sql() source", `{A}\nsource: s is duckdb.sql("SELECT 1 AS a")\n`],
   [
      "a source whose build reads the current time",
      `${T}{A}\nsource: s is t -> { where: ts::timestamp < now; select: * }\n`,
   ],
   [
      "a given in the persisted query",
      `${G}${T}{A}\nsource: s is t -> { where: b = $C; select: * }\n`,
   ],
   [
      "a given in its own extend",
      `${G}${T}{A}\nsource: s is (t -> { select: * }) extend { where: b = $C }\n`,
   ],
   [
      "an #(authorize) gate",
      `${G}${T}#(authorize) $C = 'x'\n{A}\nsource: s is t -> { group_by: a, b }\n`,
   ],
   [
      "an #(access_filter) gate",
      `${G}${T}#(access_filter) b = $C\n{A}\nsource: s is t -> { group_by: a, b }\n`,
   ],
   ["name=", `${T}{A} name="my_tbl"\nsource: s is t -> { group_by: a }\n`],
   [
      "freshness",
      `${T}{A} freshness.window="1h"\nsource: s is t -> { group_by: a }\n`,
   ],
   [
      "query_metadata",
      `${T}{A} query_metadata { team="x" }\nsource: s is t -> { group_by: a }\n`,
   ],
   [
      "an incremental refresh",
      `${T}{A} refresh=incremental watermark=ts\nsource: s is t -> { select: a, ts is ts::timestamp }\n`,
   ],
   [
      "a source over another",
      `${T}{A}\nsource: up is t -> { select: * }\n{A}\nsource: s is up -> { group_by: a }\n`,
   ],
   [
      "an extension that only inherits it",
      `${T}{A}\nsource: s is t -> { group_by: a }\nsource: s2 is s extend { dimension: c is a + 1 }\n`,
   ],
   [
      "an unbound parameter",
      `{A}\nsource: s(x::number) is duckdb.table('t.csv') extend { where: a > x }\n`,
   ],
   [
      "a table-shaped source",
      `${T}{A}\nsource: s is t extend { where: a > 0 }\n`,
   ],
   [
      "an inline join",
      `${T}{A}\nsource: s is t extend { join_one: j is t on j.a = a }\n`,
   ],
];

describe("#@ persist on a source plans as #(materialize)", () => {
   for (const [label, body] of SHAPES) {
      it(label, async () => {
         const persist = await plan(
            `${FLAGS}${body.replaceAll("{A}", "#@ persist")}`,
         );
         const materialize = await plan(
            `${FLAGS}${body.replaceAll("{A}", "#(materialize)")}`,
         );
         const { deprecated, ...rest } = persist;
         const { deprecated: none, ...expected } = materialize;
         expect(rest).toEqual(expected);
         expect(none).toEqual([]);
         // A Publisher key on the line still warns, once per source.
         expect(deprecated.length > 0).toBe(body.includes("{A} "));
      });
   }

   it("is looser for a table-shaped source: it builds, where it failed the load as persist-not-materializable", async () => {
      const p = await plan(
         `${FLAGS}${T}#@ persist\nsource: s is t extend { where: a > 0 }\n`,
      );
      expect(p.gate).toBe("");
      expect(p.sources.map((s: { name: string }) => s.name)).toEqual(["s"]);
      expect(JSON.stringify(p)).not.toContain("persist-not-materializable");
   });

   it("keeps a source that writes both invalid", async () => {
      const p = await plan(
         `${FLAGS}${T}#@ persist\n#(materialize)\nsource: s is t -> { group_by: a }\n`,
      );
      expect(p.gate).toContain("[materialize-invalid]");
      expect(p.sources).toEqual([]);
   });
});

describe("the #@ route read whole", () => {
   /** `s`'s own notes read as `#(materialize)`, in a compile of `text`. */
   async function readAsMaterialize(text: string) {
      const { conns, base } = packageOf(text);
      const runtime = new Runtime({
         urlReader: reader(new Map()),
         connections: conns,
      });
      const contents = modelDefOf(
         await runtime.getModel(new URL("m.malloy", base)),
      ).contents as unknown as Record<string, Record<string, unknown>>;
      const def = contents["s"];
      const notes = materializeNotes(
         def,
         declaredNotes(def as Parameters<typeof declaredNotes>[0], contents),
      );
      return readNotes(notes, "materialize");
   }

   it("applies a later line's -key to an earlier line's key", async () => {
      const { tag, log } = await readAsMaterialize(
         `${FLAGS}${T}#@ persist name="kept" refresh=incremental watermark=ts\n#@ -refresh -watermark\nsource: s is t -> { select: a, ts is ts::timestamp }\n`,
      );
      expect(log.filter((m) => m.severity === "error")).toEqual([]);
      expect(tag.text("name")).toBe("kept");
      expect(tag.has("refresh")).toBe(false);
      expect(tag.has("watermark")).toBe(false);
      expect(tag.has("persist")).toBe(false);
   });

   it("reads a block note", async () => {
      const { tag, log } = await readAsMaterialize(
         `${FLAGS}${T}#|@\npersist\nname="blk"\n|#\nsource: s is t -> { group_by: a }\n`,
      );
      expect(log.filter((m) => m.severity === "error")).toEqual([]);
      expect(tag.text("name")).toBe("blk");
      expect(tag.has("persist")).toBe(false);
   });

   it("hands a block note that reads the environment to the reader as written", async () => {
      const p = await plan(
         `${FLAGS}${T}#|@\npersist\nname=@env.TABLE_NAME\n|#\nsource: s is t -> { group_by: a }\n`,
      );
      expect(p.gate).toContain("reads the server's environment");
      expect(p.sources).toEqual([]);
   });
});

describe("what a downstream of #@ persist sources reads", () => {
   const packages = planPackages();
   const TWO = `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
#@ persist name="pa"
source: pa is raw -> { group_by: id, c }
#@ persist name="pb"
source: pb is raw2 -> { group_by: id, e }
`;

   it("refuses a persisted view over a join of two stored sources, upstream_table_unusable", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${TWO}source: v is pb extend {
  join_one: pa on pa.id = id
  #(materialize) name="vv"
  view: by_c is { group_by: pa.c, aggregate: n is count() }
}
`,
      });
      const refused = Object.values(
         derivePackagePlan(c, null).plan?.refusedSources ?? {},
      );
      expect(refused.map((r) => [r.name, r.reason])).toEqual([
         ["v__by_c__view", "upstream_table_unusable"],
      ]);
   });

   it("refuses a rollup over a source joining two stored sources, upstream_table_unusable", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${TWO}source: r is pb extend {
  join_one: pa on pa.id = id
  #(rollup) grain=["e"]
  measure: n is count()
}
`,
      });
      const refused = Object.values(
         derivePackagePlan(c, null).plan?.refusedSources ?? {},
      );
      expect(refused.map((r) => r.reason)).toEqual(["upstream_table_unusable"]);
   });

   for (const spelling of ["#@ persist", "#(materialize)"]) {
      it(`plans a ${spelling} source the file does not export`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `##! experimental { persistence }
source: t is duckdb.sql("SELECT 1 AS a, 2 AS b")
${spelling}
source: q is t -> { group_by: a }
${spelling}
source: r is t -> { group_by: b }
export { r }
`,
         });
         const plan = derivePackagePlan(c, null).plan;
         expect(
            Object.values(plan?.sources ?? {})
               .map((s) => s.name)
               .sort(),
         ).toEqual(["q", "r"]);
         expect(Object.values(plan?.refusedSources ?? {})).toEqual([]);
      });
   }

   it("plans a #@ persist source declared under a dot directory, as #(materialize)", async () => {
      const { c } = await packages.plan({
         ".lib/b.malloy": `##! experimental { persistence }
source: t is duckdb.sql("SELECT 1 AS a")
#@ persist
source: s is t -> { group_by: a }
`,
         "m.malloy": `##! experimental { persistence }
import { s } from ".lib/b.malloy"
source: r is s extend { dimension: c is a + 1 }
`,
      });
      const plan = derivePackagePlan(c, null).plan;
      expect(
         Object.values(plan?.sources ?? {}).map((s) => [s.name, s.origin]),
      ).toEqual([["s", "materialize"]]);
   });
});
