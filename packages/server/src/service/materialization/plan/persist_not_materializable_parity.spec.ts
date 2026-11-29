// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `persist-not-materializable`, pinned at its boundary. An OWN `#@ persist`
 * on a table-shaped source is an invalid annotation: the finding's code, its
 * `malformed` tier, its exact message, the load failure it causes and the run's refusal of the package are
 * all fixed here, together with the query-shaped neighbours that persist and
 * the parameterized ones that are refused rather than failed.
 *
 * Written against the planner that found these sources as the ones Malloy's
 * persistence walk left out; the persist leg, which reads ownership
 * directly, passes it with one difference, marked below: an extension that
 * only inherits the line gets no finding of its own (the declaring source's
 * finding, and the load failure, stay).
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
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../../package_load/package_load_pool";
import { BadRequestError } from "../../../errors";
import { Environment } from "../../environment";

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

/** The message `persist-not-materializable` carries for `name`. */
function expectedMessage(name: string): string {
   return (
      `#@ persist source "${name}" is not a source Malloy can ` +
      `materialize: only a query or aggregate source builds, and a ` +
      `filtered pass-through, a table with only added fields, or an ` +
      `unbound parameterized source does not. ` +
      "Mark a table-shaped source `#(materialize)` instead, " +
      "which stores a table-shaped source as well as a " +
      "query-shaped one; or persist a query source over it, " +
      "invoke a parameterized source with a bound argument, or " +
      "remove the annotation"
   );
}

interface Planned {
   findings: {
      code: string;
      tier: string;
      subject?: string;
      message: string;
   }[];
   /** The load's (and so the run's) refusal text; empty when it loads. */
   gate: string;
   /** Source names in the wire plan's `sources`. */
   planned: string[];
   /** `name: reason` of each `refusedSources` entry. */
   refused: string[];
   /** `name: reason` of each omission. */
   omitted: string[];
}

/** Plan `text` as `m.malloy` alone, as a package load plans it. */
async function plan(text: string): Promise<Planned> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pnm-parity-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "t.csv"), "a,b\n1,x\n2,y\n");
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({
      env: {},
   });
   try {
      const base = pathToFileURL(dir + "/");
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
      const nameOf = (sourceID: string) => sourceID.split("@")[0];
      return {
         findings: packagePlan.annotationFindings.map((f) => ({
            code: f.code,
            tier: f.tier,
            ...(f.subject !== undefined ? { subject: f.subject } : {}),
            message: f.message,
         })),
         gate: runLoadGateText(packagePlan, {
            versionScoped: false,
         }),
         planned: Object.values(wire?.sources ?? {})
            .map((s) => s.name)
            .sort(),
         refused: Object.values(wire?.refusedSources ?? {})
            .map((r) => `${r.name}: ${r.reason}`)
            .sort(),
         omitted: [...(wire?.omittedSources ?? [])]
            .map((o) => `${nameOf(o.sourceID)}: ${o.reason}`)
            .sort(),
      };
   } finally {
      restore();
   }
}

const FLAGS = "##! experimental { persistence parameters }\n";
const T = `source: t is duckdb.table('t.csv')\n`;

/** The cases that fail the load, each by the source the finding names. */
const MALFORMED: [label: string, text: string, subjects: string[]][] = [
   [
      "own #@ persist on t extend { where: … }",
      `${FLAGS}${T}#@ persist\nsource: s is t extend { where: a > 0 }\n`,
      ["s"],
   ],
   [
      "own #@ persist on t extend { dimension: … }",
      `${FLAGS}${T}#@ persist\nsource: s is t extend { dimension: c is a + 1 }\n`,
      ["s"],
   ],
   [
      "own #@ persist on a bare table source",
      `${FLAGS}#@ persist\nsource: s is duckdb.table('t.csv')\n`,
      ["s"],
   ],
   [
      "own #@ persist on a table-shaped unbound parameterized source",
      `${FLAGS}#@ persist\nsource: s(x::number) is duckdb.table('t.csv') extend { where: a > x }\n`,
      ["s"],
   ],
   [
      // The extension only inherits the line, so it gets no finding of its
      // own: the declaring source's finding stays, and the load still fails
      // (plan-diff class E5; the walk this replaced raised a second one).
      "inherited-only #@ persist on a table-shaped extend of a table-shaped persisted source",
      `${FLAGS}${T}#@ persist\nsource: s is t extend { where: a > 0 }\nsource: s2 is s extend { where: a < 9 }\n`,
      ["s"],
   ],
];

describe("persist-not-materializable: the malformed cases", () => {
   {
      for (const [label, text, subjects] of MALFORMED) {
         it(`${label}: a malformed finding, word for word, that fails the load and the run`, async () => {
            const out = await plan(text);
            const findings = out.findings.filter(
               (f) => f.code === "persist-not-materializable",
            );
            expect(findings).toEqual(
               subjects.map((subject) => ({
                  code: "persist-not-materializable",
                  tier: "malformed",
                  subject,
                  message: expectedMessage(subject),
               })),
            );
            // The load's text, which is also the run's refusal: one line
            // per finding, exactly.
            expect(out.gate.split("\n").sort()).toEqual(
               subjects.map(
                  (subject) =>
                     `m.malloy: ${expectedMessage(subject)}. [persist-not-materializable]`,
               ),
            );
         });
      }
   }
});

describe("persist-not-materializable: the query-shaped neighbours persist", () => {
   const PERSISTS: [label: string, text: string][] = [
      [
         "own #@ persist on q extend { dimension: … } where q is t -> { … }",
         `${FLAGS}${T}source: q is t -> { group_by: a, b }\n#@ persist name="s_t"\nsource: s is q extend { dimension: c is a + 1 }\n`,
      ],
      [
         "own #@ persist on t -> { … } extend { dimension: … }",
         `${FLAGS}${T}#@ persist name="s_t"\nsource: s is t -> { group_by: a, b } extend { dimension: c is a + 1 }\n`,
      ],
      [
         "own #@ persist on conn.sql(…)",
         `${FLAGS}#@ persist name="s_t"\nsource: s is duckdb.sql("""SELECT 1 AS a, 'x' AS b""")\n`,
      ],
   ];
   for (const [label, text] of PERSISTS) {
      it(`${label}: planned, with no finding and no load failure`, async () => {
         const out = await plan(text);
         expect(
            out.findings.filter((f) => f.code === "persist-not-materializable"),
         ).toEqual([]);
         expect(out.gate).toBe("");
         expect(out.planned).toEqual(["s"]);
      });
   }
});

describe("persist-not-materializable: parameterized sources are never malformed", () => {
   // A parameter a query-shaped source's pipeline reads cannot be left
   // unbound: Malloy refuses to compile the model ("Argument not provided for
   // required parameter"), so the load fails on the compile error before any
   // plan. The parameterized query-shaped source Malloy compiles declares a
   // parameter its pipeline does not read, which is what is pinned here.
   const QUERY_PARAM = (placement: string) =>
      `${FLAGS}${T}#@ persist ${placement}\nsource: s(x::number) is t -> { group_by: a, b }\n`;

   const outcome = (out: Planned) => ({
      findings: out.findings.map((f) => f.code),
      gate: out.gate,
      planned: out.planned,
      refused: out.refused,
      omitted: out.omitted,
   });

   it("a query-shaped source with an unbound parameter it does not read, storage=: planned, as on the database tier", async () => {
      expect(
         outcome(await plan(QUERY_PARAM('name="s_t" storage="lake"'))),
      ).toEqual({
         findings: [],
         gate: "",
         planned: ["s"],
         refused: [],
         omitted: [],
      });
   });

   it("a query-shaped source whose own field reads an unbound parameter, storage=: refused free_parameter", async () => {
      expect(
         outcome(
            await plan(
               `${FLAGS}${T}#@ persist name="s_t" storage="lake"\nsource: s(x::number) is t -> { group_by: a, b } extend { dimension: over is a > x }\n`,
            ),
         ),
      ).toEqual({
         findings: [],
         gate: "",
         planned: [],
         refused: ["s: free_parameter"],
         omitted: [],
      });
   });

   it("a query-shaped source with an unbound parameter it does not read, database tier: planned (Malloy keys it)", async () => {
      expect(outcome(await plan(QUERY_PARAM('name="s_t"')))).toEqual({
         findings: [],
         gate: "",
         planned: ["s"],
         refused: [],
         omitted: [],
      });
   });

   it("#(materialize) on a table source with an unbound parameter it does not read: planned, not malformed", async () => {
      expect(
         outcome(
            await plan(
               `${FLAGS}#(materialize) name="s_t"\nsource: s(x::number) is duckdb.table('t.csv')\n`,
            ),
         ),
      ).toEqual({
         findings: [],
         gate: "",
         planned: ["s"],
         refused: [],
         omitted: [],
      });
   });

   it("#(materialize) on a table source whose where: reads an unbound parameter: refused free_parameter, not malformed", async () => {
      expect(
         outcome(
            await plan(
               `${FLAGS}#(materialize) name="s_t"\nsource: s(x::number) is duckdb.table('t.csv') extend { where: a > x }\n`,
            ),
         ),
      ).toEqual({
         findings: [],
         gate: "",
         planned: [],
         refused: ["s: free_parameter"],
         omitted: [],
      });
   });

   const TABLE_PARAM = `source: s(x::number) is duckdb.table('t.csv')`;

   it("#(materialize) storage= on a table source with an unbound parameter it does not read: planned", async () => {
      expect(
         outcome(
            await plan(
               `${FLAGS}#(materialize) storage="lake"\n${TABLE_PARAM}\n`,
            ),
         ),
      ).toEqual({
         findings: [],
         gate: "",
         planned: ["s"],
         refused: [],
         omitted: [],
      });
   });

   it("#(materialize) on a query-shaped source with an unbound parameter it does not read: planned", async () => {
      expect(
         outcome(
            await plan(
               `${FLAGS}${T}#(materialize) name="s_t"\nsource: s(x::number) is t -> { group_by: a, b }\n`,
            ),
         ),
      ).toEqual({
         findings: [],
         gate: "",
         planned: ["s"],
         refused: [],
         omitted: [],
      });
   });

   it("#(materialize) on an extension that forwards a parameter its base reads: refused free_parameter", async () => {
      expect(
         outcome(
            await plan(
               `${FLAGS}source: s(x::number) is duckdb.table('t.csv') extend { where: a > x }\n#(materialize) name="s2_t"\nsource: s2(y::number) is s(x is y)\n`,
            ),
         ),
      ).toEqual({
         findings: [],
         gate: "",
         planned: [],
         refused: ["s2: free_parameter"],
         omitted: [],
      });
   });

   it("#(materialize) on a parameter forwarded through two extensions: refused when the first source reads it (fail closed), planned when none does", async () => {
      const chain = (where: string) =>
         `${FLAGS}source: s(x::number) is duckdb.table('t.csv')${where}\nsource: s2(y::number) is s(x is y)\n#(materialize) name="s3_t"\nsource: s3(z::number) is s2(y is z)\n`;
      expect(outcome(await plan(chain(" extend { where: a > x }")))).toEqual({
         findings: [],
         gate: "",
         planned: [],
         refused: ["s3: free_parameter"],
         omitted: [],
      });
      expect(outcome(await plan(chain("")))).toEqual({
         findings: [],
         gate: "",
         planned: ["s3"],
         refused: [],
         omitted: [],
      });
   });

   it("an invalid #(materialize) on a parameterized source still fails the load, word for word", async () => {
      // The control: the same declaration on a source with no parameter.
      const invalid = (source: string) =>
         plan(`${FLAGS}#(materialize) inline=["nope"]\n${source}\n`);
      const control = await invalid(`source: s is duckdb.table('t.csv')`);
      const parameterized = await invalid(TABLE_PARAM);
      expect(control.gate).toContain("[materialize-invalid]");
      expect(outcome(parameterized)).toEqual(outcome(control));
   });

   it("an invalid incremental declaration on a parameterized source fails the load, under #(materialize) and #@ persist", async () => {
      const cases: [label: string, text: (source: string) => string][] = [
         [
            "#(materialize)",
            (source) =>
               `${FLAGS}#(materialize) name="s_t" refresh=incremental\n${source}\n`,
         ],
         [
            "#(materialize) storage=",
            (source) =>
               `${FLAGS}#(materialize) name="s_t" storage="lake" refresh=incremental\n${source}\n`,
         ],
      ];
      for (const [label, text] of cases) {
         // The control: the same declaration on a source with no parameter.
         const control = await plan(text(`source: s is duckdb.table('t.csv')`));
         const parameterized = await plan(text(TABLE_PARAM));
         for (const out of [control, parameterized]) {
            expect({ label, gate: out.gate }).toEqual({
               label,
               gate: expect.stringContaining("[materialize-invalid]"),
            });
            expect(out.gate).toContain("no watermark=");
         }
      }
      for (const placement of ['name="s_t"', 'name="s_t" storage="lake"']) {
         const out = await plan(
            `${FLAGS}${T}#@ persist ${placement} refresh=incremental\nsource: s(x::number) is t -> { group_by: a, b }\n`,
         );
         expect({ placement, gate: out.gate }).toEqual({
            placement,
            gate: expect.stringContaining("[persist-invalid]"),
         });
         expect(out.gate).toContain("no watermark=");
      }
   });

   it("an extension of a #(materialize) parent refused free_parameter is refused too, never built from raw; over a parent that reads none, both are planned", async () => {
      const text = (parentWhere: string) =>
         `${FLAGS}#(materialize) name="s_t"\nsource: s(x::number) is duckdb.table('t.csv')${parentWhere}\n#(materialize) name="s1_t"\nsource: s1 is s(x is 1) extend { where: a > 1 }\n`;
      expect(outcome(await plan(text(" extend { where: a > x }")))).toEqual({
         findings: [],
         gate: "",
         planned: [],
         refused: ["s1: upstream_table_unusable", "s: free_parameter"],
         omitted: [],
      });
      expect(outcome(await plan(text("")))).toEqual({
         findings: [],
         gate: "",
         planned: ["s", "s1"],
         refused: [],
         omitted: [],
      });
   });

   it("the advised form, a query source over a bound invocation, plans under #(materialize) and #@ persist", async () => {
      const BASE = `${FLAGS}source: s(x::number) is duckdb.table('t.csv') extend { where: a > x }\n`;
      for (const line of [
         '#(materialize) name="s1_t"',
         '#@ persist name="s1_t"',
      ]) {
         expect(
            outcome(
               await plan(
                  `${BASE}${line}\nsource: s1 is s(x is 1) -> { select: * }\n`,
               ),
            ),
         ).toEqual({
            findings: [],
            gate: "",
            planned: ["s1"],
            refused: [],
            omitted: [],
         });
      }
   });
});

describe("persist-not-materializable: a real package load", () => {
   it(
      "fails, with each finding's line in the error, for every malformed case",
      async () => {
         const { restore } = installSettings({
            env: {},
         });
         // The load worker reads its settings when it starts.
         await __setPackageLoadPoolForTests(new PackageLoadPool(1));
         try {
            for (const [label, text, subjects] of MALFORMED) {
               const root = fs.mkdtempSync(path.join(os.tmpdir(), "pnm-load-"));
               dirs.push(root);
               writePackageFiles(
                  path.join(root, "pkg"),
                  { "m.malloy": text, "t.csv": "a,b\n1,x\n2,y\n" },
                  { manifest: { name: "pkg", description: "fixture" } },
               );
               const env = await Environment.create("testEnv", root, []);
               let error: unknown;
               try {
                  await env.addPackage("pkg");
               } catch (e) {
                  error = e;
               }
               expect(error, label).toBeInstanceOf(BadRequestError);
               for (const subject of subjects) {
                  expect((error as Error).message, label).toContain(
                     `m.malloy: ${expectedMessage(subject)}. [persist-not-materializable]`,
                  );
               }
            }
         } finally {
            await __setPackageLoadPoolForTests(null);
            restore();
         }
      },
      { timeout: 120000 },
   );
});
