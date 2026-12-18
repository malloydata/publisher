// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ persist` on a source is a synonym of `#(materialize)`: bare or keyed,
 * its own `#@` notes are read as the one `#(materialize)` line they mean
 * (`materializeNotes`), so the two spellings plan alike, shape by shape:
 * the same plan entry, refusals and load verdict. A query-shaped source keeps
 * the address its `#@ persist` table had (pinned below). The keyed form still
 * warns `deprecated-persist-keys`.
 *
 * What changed for a source written with `#@ persist`, pinned here and in
 * the release's migration note:
 *
 *  - looser: a table-shaped source (a filtered pass-through, a table with
 *    added fields, a source with a reference join) builds, where it failed
 *    the load as `persist-not-materializable`. (`inline=` is a key only
 *    `#(materialize)` reads; on `#@ persist` it fails the load.)
 *
 * A persisted view or a rollup over a source that joins two stored sources
 * still builds over both tables, and one over a stored source declared in
 * another file over that source's table, in either spelling.
 */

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
import { modelDefOf } from "../../governance/ir/compiled_model";
import { declaredNotes } from "../../governance/ir/declared_notes";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   materializePlanNamed,
   planPackages,
} from "../../../test_helpers/materialization_fixture";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";
import { materializeNotes, readNotes } from "./declaration";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
} from "./addressing";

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
      // The directory differs per package, spelled as a path and, in a
      // sourceID, as a URL (on Windows the two differ). A query-shaped
      // `#@ persist` source's build is the source itself, at its table's
      // address (pinned below), so its address and SQL are compared there.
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
         findings: packagePlan.annotationFindings
            .filter((f) => !DEPRECATED.has(f.code))
            .map((f) => `${f.code} [${f.outcome}] ${f.subject}: ${f.message}`),
         deprecated: packagePlan.annotationFindings
            .filter((f) => DEPRECATED.has(f.code))
            .map((f) => `${f.code} ${f.subject}`)
            .sort(),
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

/** The deprecation codes `#@ persist` adds over `#(materialize)`. */
const DEPRECATED: ReadonlySet<string> = new Set([
   "deprecated-persist",
   "deprecated-persist-keys",
]);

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
      "a source with a reference join",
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
         // Each source whose own statement writes the line warns, once: with
         // deprecated-persist-keys when the line carries a Publisher key (only
         // `s` does), else deprecated-persist. An extension that only
         // inherits it warns nothing.
         const declaring = [...body.matchAll(/\{A\}[^\n]*\nsource: (\w+)/g)]
            .map((m) => m[1])
            .sort();
         expect(deprecated).toEqual(
            declaring.map(
               (name) =>
                  `${body.includes("{A} ") ? "deprecated-persist-keys" : "deprecated-persist"} ${name}`,
            ),
         );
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
   const TWO = (spelling: string) => `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""") extend { primary_key: id }
source: raw2 is duckdb.sql("""SELECT 1 AS id, 'B' AS e""") extend { primary_key: id }
${spelling} name="pa"
source: pa is raw -> { group_by: id, c }
${spelling} name="pb"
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

   for (const spelling of ["#@ persist", "#(materialize)"]) {
      it(`builds a persisted view over a join of two ${spelling} sources over both tables`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${TWO(spelling)}source: v is pb extend {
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

      it(`builds a rollup over a source joining two ${spelling} sources over both tables`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${TWO(spelling)}source: r is pb extend {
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
            manifest.update(
               computeSourceEntityId(t.source, c.connectionDigests),
               {
                  tableName: table,
               },
            );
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

      it(`builds a rollup over a source joining two ${spelling} sources over the one table it reads`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${TWO(spelling)}source: r is pb extend {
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

      it(`builds a rollup over a ${spelling} base declared in another file over its table`, async () => {
         const { c } = await packages.plan({
            "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""")
${spelling} name="pa"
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

      it(`builds a persisted view over a ${spelling} base declared in another file over its table`, async () => {
         const { c } = await packages.plan({
            "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""")
${spelling} name="pa"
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
   }

   for (const spelling of ["#@ persist", "#(materialize)"]) {
      it(`refuses a ${spelling} source the file does not export`, async () => {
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
         ).toEqual(["r"]);
         expect(
            Object.values(plan?.refusedSources ?? {}).map((r) => [
               r.name,
               r.reason,
            ]),
         ).toEqual([["q", "generated_build_failed"]]);
      });
   }
});

/**
 * A `#@ persist` source keeps the address its table had before `#@ persist`
 * was read as `#(materialize)`, so upgrading rebuilds nothing and an
 * incremental source does not seed again. Each address is the one the
 * persist leg planned for the same model, recorded under the fixture's
 * connection digest.
 */
describe("a #@ persist source keeps its table's address", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b, TIMESTAMP '2026-01-01' AS ts")
`;
   const QUERY = "source: s is raw -> { group_by: a; aggregate: t is b.sum() }";
   const SHAPES: [string, string, string][] = [
      [
         "bare",
         `#@ persist\n${QUERY}\n`,
         "15af1273c26a9f77a8fc18cb8abd159a6284412948df0753069eeeb40e46f0d1",
      ],
      [
         "keyed",
         `#@ persist name="s_t"\n${QUERY}\n`,
         "15af1273c26a9f77a8fc18cb8abd159a6284412948df0753069eeeb40e46f0d1",
      ],
      [
         "incremental",
         `#@ persist name="s_i" refresh="incremental" watermark="ts"\nsource: s is raw -> { group_by: ts; aggregate: t is b.sum() }\n`,
         "65eca535bc80a5d5302e0298117b69f4411aa087cb358caecb5660393ec9a340",
      ],
      [
         "with extend dimensions and measures",
         `#@ persist\n${QUERY} extend { dimension: a2 is a + 1\n measure: tt is t.sum() }\n`,
         "15af1273c26a9f77a8fc18cb8abd159a6284412948df0753069eeeb40e46f0d1",
      ],
      [
         "with a given-reading where: in its extend",
         `given: G :: number is 1\n#@ persist\nsource: s is (raw -> { select: a, b }) extend { where: a = $G }\n`,
         "d28a06eaadbf978e156db863b9e9eb1e2b1194d998d66711381c86d372b47513",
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
 * A refused `#@ persist` source is no table, and no member of its build's
 * name fold. Here `q` inherits `p`'s given-reading `where:` and is refused
 * (`inherited_where_with_given`); `p` and `q` compile to one build. On main
 * their two `name=`s folded each into its own address
 * (`001e1b43…`), so `p` now moves to a lone `p`'s address and rebuilds once;
 * every other shape keeps its address. Addresses under the fixture's digest.
 */
describe("a #@ persist source whose sibling on its build is refused", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b, TIMESTAMP '2026-01-01' AS ts")
given: G :: number is 1
`;
   const chain = (p: string, q: string) =>
      `${p}\nsource: p is (raw -> { select: a, b }) extend { where: a = $G }\n` +
      `${q}\nsource: q is p extend { dimension: c is a + 1 }\n`;
   const outcome = async (model: string) => {
      const { c } = await packages.plan({ "m.malloy": RAW + model });
      const pp = derivePackagePlan(c, null);
      return {
         sources: Object.values(pp.plan?.sources ?? {}).map((s) => [
            s.name,
            s.origin,
            s.sourceEntityId,
         ]),
         refused: Object.values(pp.plan?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
         ]),
         // The given-reading `where:` is applied at read, never built in.
         readTime: Object.values(pp.materializePlans).map((m) => [
            m.sourceName,
            (m.readTimeTerms ?? []).map((t) => `${t.kind}: ${t.code}`),
         ]),
      };
   };

   it("keyed, with a keyed extension: moves to a lone p's address, rebuilt once", async () => {
      expect(
         await outcome(chain('#@ persist name="p1"', '#@ persist name="p2"')),
      ).toEqual({
         sources: [
            [
               "p",
               "materialize",
               "d28a06eaadbf978e156db863b9e9eb1e2b1194d998d66711381c86d372b47513",
            ],
         ],
         refused: [["q", "inherited_where_with_given"]],
         readTime: [["p", ["given: a = $G"]]],
      });
   });

   for (const [label, p, q] of [
      [
         "keyed p, bare extension: looser, p builds (main refused both)",
         '#@ persist name="p1"',
         "#@ persist",
      ],
      [
         "both keyed with one name=: looser, p builds (main refused both)",
         '#@ persist name="p1"',
         '#@ persist name="p1"',
      ],
   ] as const) {
      it(label, async () => {
         expect(await outcome(chain(p, q))).toEqual({
            sources: [
               [
                  "p",
                  "materialize",
                  "d28a06eaadbf978e156db863b9e9eb1e2b1194d998d66711381c86d372b47513",
               ],
            ],
            refused: [["q", "inherited_where_with_given"]],
            readTime: [["p", ["given: a = $G"]]],
         });
      });
   }

   it("one bare statement declaring both: stricter, the extension is refused (main planned it at p's address); answers and p's address unchanged", async () => {
      expect(
         await outcome(
            "#@ persist\nsource:\n  p is (raw -> { select: a, b }) extend { where: a = $G }\n  q is p extend { dimension: c is a + 1 }\n",
         ),
      ).toEqual({
         sources: [
            [
               "p",
               "materialize",
               "d28a06eaadbf978e156db863b9e9eb1e2b1194d998d66711381c86d372b47513",
            ],
         ],
         refused: [["q", "inherited_where_with_given"]],
         readTime: [["p", ["given: a = $G"]]],
      });
   });

   it("bare: looser, p builds (main refused both), at a lone bare p's address, its where: kept at read", async () => {
      expect(await outcome(chain("#@ persist", "#@ persist"))).toEqual({
         sources: [
            [
               "p",
               "materialize",
               "d28a06eaadbf978e156db863b9e9eb1e2b1194d998d66711381c86d372b47513",
            ],
         ],
         refused: [["q", "inherited_where_with_given"]],
         readTime: [["p", ["given: a = $G"]]],
      });
   });
});

/**
 * The same, for each source of a chain: a `#@ persist` source over another,
 * an extension with its own `name=`, a filtered chain, and a query-shaped
 * source that hides a column. Each is built from the warehouse, as its
 * table always was, never over its parent's table. Addresses as above.
 */
describe("every #@ persist source of a chain keeps its table's address", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence access_modifiers }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b, true AS d, true AS o")
`;
   const SHAPES: [string, string, [string, string][]][] = [
      [
         "a #@ persist extension of a #@ persist source, and its base",
         `#@ persist name="daily_tbl"
source: daily is raw -> { group_by: a; aggregate: t is b.sum(), n is count() }
#@ persist name="daily_with_avg_tbl"
source: daily_with_avg is daily extend { dimension: avg_t is t / n }
`,
         [
            [
               "daily",
               "85ee31eec9b321a0d3a57f70345176ab77fe49e7f7a2f0200b47289a9d261480",
            ],
            [
               "daily_with_avg",
               "72b4e8028a98f142b5e34eab7847d17da017e4c32d8c6f13d3198b6344622ea4",
            ],
         ],
      ],
      [
         "a filtered chain, base and child",
         `#@ persist name="fch_deals_tbl"
source: deals is raw extend { where: not d }
#@ persist name="fch_open_tbl"
source: pipeline_now is deals extend { where: o }
`,
         [
            [
               "deals",
               "d4262d4104c7e2acfbac380169fdbbc7cf65c10c266c55654c8ddaf3c063593f",
            ],
            [
               "pipeline_now",
               "810c4767886d9b67d9dacf212eb33b751fb6d23988fc8df222fa8c8802713eb4",
            ],
         ],
      ],
      [
         "an extension's own name= over an inherited #@ persist",
         `#@ persist
source: z_daily is raw -> { group_by: a; aggregate: total is b.sum() }
source: a_daily is z_daily extend { dimension: big is total > 100 }
#@ name="onx_named"
source: named is z_daily extend { dimension: doubled is total * 2 }
`,
         [
            [
               "named",
               "b57ffb72985dfe5782bbacec0dae1926ed9bd1829ecc37968c33716391225607",
            ],
            [
               "z_daily",
               "ebe669108c439f710bc195afa43e18ead92f5fc33f51a3a2d175a49497624876",
            ],
         ],
      ],
      [
         "a query-shaped source with a rename and an internal column, and a chained child",
         `#@ persist name="customers_hidden"
source: customers_hidden is raw -> { select: a, b, d } extend {
  rename: spend is b
} include { internal: d; public: * }
#@ persist name="west_spend"
source: west_spend is customers_hidden extend {
  measure: west_total is spend.sum() { where: d }
} -> { group_by: a; aggregate: west_total }
`,
         [
            [
               "customers_hidden",
               "6d4a58d348d87271857cbd901bfd4d86a64a58cbdcda4b3b8eaf6f173effb853",
            ],
            [
               "west_spend",
               "fb060b7eaca392e3358fd5dafe6d8c04f3e31dac32ad7f082c42ce27f31efd0f",
            ],
         ],
      ],
   ];
   for (const [label, model, addresses] of SHAPES) {
      it(label, async () => {
         const { c } = await packages.plan({ "m.malloy": RAW + model });
         const plan = derivePackagePlan(c, null).plan;
         expect(
            Object.values(plan?.sources ?? {})
               .map((s) => [s.name, s.sourceEntityId])
               .sort(),
         ).toEqual(addresses);
      });
   }
});

/**
 * A query over a stored source whose table is its own output (a `#@ persist`
 * source's identity build) reads that table, as Malloy's own persistence
 * read it on main: the build depends on it, at main's address. The query's
 * own spelling does not matter. A query over a `#(materialize)` source is
 * built from the warehouse, as on main.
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
   for (const [parent, child, reads] of [
      ["#@ persist", "#@ persist", true],
      ["#@ persist", "#(materialize)", true],
      ["#(materialize)", "#(materialize)", true],
      ["#(materialize)", "#@ persist", true],
   ] as const) {
      it(`${child} over ${parent}: ${reads ? "reads its table" : "built from the warehouse"}`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${RAW}${parent} name="rt_a"
source: a is raw -> { select: cat, amt }
${child} name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
         });
         expect(dependsOf(c).b).toEqual(reads ? ["a"] : []);
      });
   }

   it("reads a #@ persist source's table in another file", async () => {
      const { c } = await packages.plan({
         "a.malloy": `${RAW}#@ persist name="rt_a"
source: a is raw -> { select: cat, amt }
`,
         "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
#@ persist name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
      });
      expect(dependsOf(c).b).toEqual(["a"]);
   });

   // A query over a `#(materialize)` parent reads the parent's build source,
   // so its build SQL, and its address, is that read: pinned for the flip.
   it("addresses #(materialize) over #(materialize) by its read of the parent's table", async () => {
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
         ["a", "812d9294b12f"],
         ["b", "f2dba9ab9cb3"],
      ]);
   });

   it("keeps main's address for #@ persist over #@ persist", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#@ persist name="rt_a"
source: a is raw -> { select: cat, amt }
#@ persist name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
      });
      const plan = derivePackagePlan(c, null).plan;
      expect(
         Object.values(plan?.sources ?? {})
            .map((s) => [s.name, s.sourceEntityId.slice(0, 12)])
            .sort(),
      ).toEqual([
         ["a", "f31a16560d1f"],
         ["b", "9cc3d45d0f94"],
      ]);
   });

   // The parent's table holds rows its current-time bound excludes, which it
   // applies at read; an aggregate over that table keeps no column to apply
   // it to again, so the query builds from the warehouse instead.
   const WINDOWED = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT TIMESTAMP '2001-01-01' AS ts")
#@ persist name="rt_a"
source: a is raw -> { select: ts } extend { where: ts < now - 1 day }
`;
   it("builds from the warehouse over a parent that leaves a current-time bound out", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${WINDOWED}#@ persist name="rt_b"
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
#@ persist name="rt_b"
source: b is a -> { aggregate: n is count() }
`,
      });
      expect(dependsOf(c).b).toEqual([]);
   });
});

describe("an extension's own #@ line under a #@ persist base", () => {
   const packages = planPackages();
   const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
`;
   it("inherits its base's freshness, as the #@ chain always did", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#@ persist name="base_t" freshness.window="1h" freshness.fallback="refuse"
source: base is raw -> { group_by: a; aggregate: t is b.sum() }
#@ name="child_t"
source: child is base extend { where: a > 0 }
`,
      });
      const plan = derivePackagePlan(c, null).plan;
      const child = Object.values(plan?.sources ?? {}).find(
         (s) => s.name === "child",
      );
      expect(child?.freshness).toMatchObject({
         window: "1h",
         fallback: "refuse",
      });
   });

   it("keeps its own freshness over its base's", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}#@ persist name="base_t" freshness.window="1h"
source: base is raw -> { group_by: a; aggregate: t is b.sum() }
#@ name="child_t" freshness.window="6h"
source: child is base extend { where: a > 0 }
`,
      });
      const plan = derivePackagePlan(c, null).plan;
      const child = Object.values(plan?.sources ?? {}).find(
         (s) => s.name === "child",
      );
      expect(child?.freshness).toMatchObject({ window: "6h" });
   });
});

/**
 * A parent file's companion is shared through the package plan's cache
 * whichever model compiles it first; its text is blanked the same way on
 * both paths, so an extension that inlines another `#@ persist` source of
 * that file plans alike in either model order.
 */
describe("an extension in another file over two #@ persist sources of one file", () => {
   const packages = planPackages();
   const P = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, 2 AS v")
#@ persist name="ca_a"
source: a is raw -> { select: k, v }
#@ persist name="ca_q"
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
 * warehouse and never reads a `#@ persist` parent beyond it.
 */
describe("a query over a source that opts out with #@ -persist", () => {
   const packages = planPackages();
   const A = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#@ persist name="oo_a"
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
 * A `#@ persist` query in another file over a `#@ persist` source, with a
 * dimension of its own computed in its `extend`: that dimension is not a
 * stored column, so the cross-file column check does not count it, and
 * the query still reads the parent's table.
 */
describe("a #@ persist query in another file with a computed dimension of its own", () => {
   const packages = planPackages();
   for (const spelling of ["#@ persist", "#(materialize)"]) {
      it(`reads the parent's table (${spelling})`, async () => {
         const { c } = await packages.plan({
            "a.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
#@ persist name="rt_a"
source: a is raw -> { select: cat, amt }
`,
            "m.malloy": `##! experimental { persistence }
import { a } from "a.malloy"
${spelling} name="rt_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() } extend {
  dimension: doubled is total * 2
}
`,
         });
         const b = Object.values(c.tables).find((t) => t.source.name === "b");
         expect(
            (b?.materialize?.buildsOver?.sourceID ?? "").split("@")[0],
         ).toBe("a");
         expect(
            Object.values(
               derivePackagePlan(c, null).plan?.refusedSources ?? {},
            ),
         ).toEqual([]);
      });
   }
});

/**
 * A `#@` line the source inherits that reads the environment drops the
 * whole `#@` route its inherited keys are read from. On main the source was
 * refused (`persist-invalid`); the synonym refuses it as `#(materialize)`
 * refuses a line that reads the environment, never building it without the
 * keys its own line wrote.
 */
describe("a #@ persist source under a #@ line that reads the environment", () => {
   const packages = planPackages({}, { keepIncrementalUnbuildable: true });
   const model = (meta: string) => `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS id, TIMESTAMP '2026-01-01' AS updated_at")
#@ query_metadata.note=${meta}
source: p is raw extend { primary_key: id }
#@ persist refresh="incremental" watermark="updated_at"
source: s is p extend { dimension: x is id + 1 }
`;
   it("is refused as a line that reads the environment", async () => {
      const { c } = await packages.plan(model("@env.EXAMPLE"));
      expect(materializePlanNamed(c, "s")).toBeUndefined();
      expect((c.annotationFindings ?? []).map((f) => f.code)).toEqual([
         "materialize-invalid",
      ]);
   });

   it("keeps its own incremental keys when no line reads the environment", async () => {
      const { c } = await packages.plan(model('"x"'));
      expect(materializePlanNamed(c, "s")?.persist).toMatchObject({
         refresh: "incremental",
         watermark: "updated_at",
      });
   });
});

/**
 * A source served through a `#@ persist` base's table folds its own
 * freshness keys into that table's for one release (freshness v1), unless
 * a source between them opts out with `#@ -persist`: then it reads no
 * stored table, and folds nothing.
 */
describe("freshness served through a #@ persist base, past an opt-out", () => {
   const packages = planPackages();
   const model = (optOut: string) => `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS a")
#@ persist name="fo_p" freshness.window="24h"
source: p is raw -> { select: a }
${optOut}source: mid is p extend { dimension: a2 is a + 1 }
#@ freshness.window="1h"
source: leaf is mid extend { dimension: a3 is a + 2 }
`;
   for (const [label, optOut, window] of [
      ["keeps the base's own window past the opt-out", "#@ -persist\n", "24h"],
      ["takes the reader's tighter window without it", "", "1h"],
   ] as const) {
      it(label, async () => {
         const { c } = await packages.plan({ "m.malloy": model(optOut) });
         const p = Object.values(
            derivePackagePlan(c, null).plan?.sources ?? {},
         ).find((s) => s.name === "p");
         expect(p?.freshness).toMatchObject({ window });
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
#@ persist name="oq_a"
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

describe("a #@ persist source's stored columns", () => {
   const packages = planPackages();
   it("leave out the dimensions its extend computes at read", async () => {
      const { c } = await packages.plan({
         "m.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS id")
#@ persist name="sc_s"
source: s is raw -> { select: id } extend { dimension: doubled is id * 2 }
`,
      });
      const plan = materializePlanNamed(c, "s");
      expect(plan?.columns.map((col) => col.column)).toEqual(["id"]);
      expect(plan?.storedColumns?.map((col) => col.name)).toEqual(["id"]);
   });
});
