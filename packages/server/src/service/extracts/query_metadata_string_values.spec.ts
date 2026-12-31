// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `query_metadata` holds string properties only (docs/query-metadata.md): a
 * number, a boolean or a date fails the load on `#(materialize)` and on
 * `#(extract)` alike, as `query-metadata-invalid`, and a retired `storage=`
 * declaration's refusal names the same problem.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";
import { oldKeyForms } from "../core/annotations/old_key_forms";
import { compilePackageBuildPlan } from "../materialization/plan/build_plan_compile";
import { tempBuildPlanPackages } from "../../test_helpers/incremental_test_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { planModelMaterialize } from "../materialization/plan/materialize_plan";
import { testFileURL, testSourceID } from "../../test_helpers/test_file_url";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const ROWS =
   "source: orders is pg.table('public.orders') -> { select: id, seq }";

async function scan(note: string) {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "query-metadata-typed-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), `${note}\n${ROWS}\n`);
   return scanExtracts({
      packagePath: dir,
      storage: {
         managedOver: (d: string) => (d === "lake" ? "credible" : undefined),
         sourceRoots: async () => new Map(),
      },
   });
}

function materializeRefusal(
   keys: string,
): { reason?: string; code?: string } | undefined {
   const text = `#(materialize) ${keys}`;
   return planModelMaterialize({
      orders: {
         sourceID: testSourceID("orders", "pkg", "m.malloy"),
         annotations: {
            notes: [
               {
                  text: `${text}\n`,
                  at: {
                     url: testFileURL("pkg", "m.malloy"),
                     range: {
                        start: { line: 0, character: 0 },
                        end: { line: 0, character: text.length },
                     },
                  },
               },
            ],
         },
         fields: [{ name: "id", type: "number" }],
      } as never,
   }).refused.map((r) => ({
      reason: r.reason,
      code: (r.outcome as { malformed?: string }).malformed,
   }))[0];
}

const TYPED = [
   ["query_metadata.cost_center=42", "cost_center", '"42"'],
   ["query_metadata.billable=@true", "billable", '"true"'],
   ["query_metadata.since=@2024-01-01", "since", '"@2024-01-01"'],
];

describe("a query_metadata value that is not a string", () => {
   it("fails #(materialize) and #(extract) alike, naming the property", async () => {
      for (const [keys, property, quoted] of TYPED) {
         const problem = `\`query_metadata.${property}\` must be a plain name with a string value`;
         expect([keys, materializeRefusal(keys)]).toEqual([
            keys,
            {
               reason: `#(materialize) ${problem}`,
               code: "query-metadata-invalid",
            },
         ]);
         const s = await scan(`#(extract) into="credible.orders" ${keys}`);
         expect(s.declarations).toEqual([]);
         // At the note's line (0, above the query on line 1), with the
         // value to write.
         expect([
            keys,
            s.findings.map((f) => [f.code, f.line, f.message]),
         ]).toEqual([
            keys,
            [
               [
                  "query-metadata-invalid",
                  0,
                  `#(extract) on orders: ${problem}; write \`query_metadata.${property}=${quoted}\``,
               ],
            ],
         ]);
      }
   });

   it("names the value to write at its line, on #(materialize) and #(extract) alike, as on #@ and ##", () => {
      for (const route of ["materialize", "extract"]) {
         const payload = `${route === "extract" ? 'into="credible.orders"' : 'name="ds.x"'}\n  query_metadata.cost_center=42`;
         expect([route, oldKeyForms({ route, payload })]).toEqual([
            route,
            [
               {
                  written: "query_metadata.cost_center=42",
                  rewrite: 'write `query_metadata.cost_center="42"`',
                  line: 1,
                  code: "query-metadata-invalid",
                  message:
                     "`query_metadata.cost_center` must be a plain name with a string value",
               },
            ],
         ]);
      }
   });

   it("fails the load once, at its line, only for the value in effect: never one a later note deletes or sets again", async () => {
      const packages = tempBuildPlanPackages();
      const { restore } = installSettings({ env: {} });
      try {
         const gateLines = async (notes: string) => {
            const pkg = await packages.create({
               "m.malloy": `source: o is duckdb.sql("SELECT 1 AS a")\n${notes}\nsource: by_a is o -> { group_by: a }\n`,
            });
            const plan = await compilePackageBuildPlan(pkg);
            // Only this check's lines: a second `#(materialize)` note, or a
            // key written twice, fails the load on its own as
            // `materialize-multi-declaration`, which is not what this reads.
            return [
               ...(plan.annotationFindings ?? [])
                  .filter((f) => f.outcome === "malformed")
                  .map((f) => f.message),
               ...(plan.modelGateLines?.nearMiss ?? []),
            ].filter(
               (line) => !line.endsWith("[materialize-multi-declaration]"),
            );
         };
         expect(
            await gateLines(
               '#(materialize) name="ds.x" query_metadata.team=42 query_metadata.tier="gold"',
            ),
         ).toEqual([
            'm.malloy line 2: `query_metadata.team` must be a plain name with a string value; write `query_metadata.team="42"`. [query-metadata-invalid]',
         ]);
         for (const notes of [
            '#(materialize) name="ds.x" query_metadata.team=42 query_metadata.tier="gold"\n#(materialize) -query_metadata.team',
            '#(materialize) name="ds.x" query_metadata.team=42 -query_metadata.team query_metadata.tier="gold"',
            // Set again to a string, in a later note or later in its own.
            '#(materialize) name="ds.x" query_metadata.team=42\n#(materialize) query_metadata.team="ok"',
            '#(materialize) name="ds.x" query_metadata.team=42 query_metadata.team="ok"',
         ]) {
            expect([notes, await gateLines(notes)]).toEqual([notes, []]);
         }
         // The same on a view: its later note sets it to a string.
         const viewPkg = await packages.create({
            "m.malloy": `source: o is duckdb.sql("SELECT 1 AS a") extend {
  #(materialize) query_metadata.cost_center=42
  #(materialize) query_metadata.cost_center="ok"
  view: v is { group_by: a }
}
`,
         });
         const viewPlan = await compilePackageBuildPlan(viewPkg);
         expect(
            [
               ...(viewPlan.annotationFindings ?? [])
                  .filter((f) => f.outcome === "malformed")
                  .map((f) => f.message),
               ...(viewPlan.modelGateLines?.nearMiss ?? []),
            ].filter(
               (line) => !line.endsWith("[materialize-multi-declaration]"),
            ),
         ).toEqual([]);
         // Set again to another typed value: the last one, at its line.
         expect(
            await gateLines(
               '#(materialize) name="ds.x" query_metadata.team=42\n#(materialize) query_metadata.team=@true',
            ),
         ).toEqual([
            'm.malloy line 3: `query_metadata.team` must be a plain name with a string value; write `query_metadata.team="true"`. [query-metadata-invalid]',
         ]);
         // Read as MOTLY reads it, never as text.
         const TEAM = (line: number, value = '"42"') =>
            `m.malloy line ${line}: \`query_metadata.team\` must be a plain name with a string value; write \`query_metadata.team=${value}\`. [query-metadata-invalid]`;
         for (const [notes, lines] of [
            // The same typed value twice: still in effect.
            [
               '#(materialize) name="ds.x" query_metadata.team=42 query_metadata.team=42',
               [TEAM(2)],
            ],
            // A string that holds the text of an assignment sets nothing.
            [
               '#(materialize) name="ds.x" query_metadata.team=42 query_metadata.note=" query_metadata.team=1"',
               [TEAM(2)],
            ],
            // Deleted, then set again typed: MOTLY keeps the deletion (the
            // deleted-key-reset warning says so), so no reader reads it.
            [
               '#(materialize) name="ds.x" query_metadata.team=42 -query_metadata.team query_metadata.team=@true',
               [],
            ],
            // The spaced form, then a string.
            [
               '#(materialize) name="ds.x" query_metadata.team = 42\n#(materialize) query_metadata.team="ok"',
               [],
            ],
            // The block form, then a string, in one note and in a later one.
            [
               '#(materialize) name="ds.x" query_metadata { team=42 } query_metadata.team="ok"',
               [],
            ],
            [
               '#(materialize) name="ds.x" query_metadata.team=42\n#(materialize) query_metadata { team="ok" }',
               [],
            ],
            // The block form typed, in effect, placed at its line.
            [
               '#(materialize) name="ds.x" query_metadata { team=42 }',
               [TEAM(2)],
            ],
         ] as const) {
            expect([notes, await gateLines(notes)]).toEqual([
               notes,
               [...lines],
            ]);
         }
         // `##` and `#@ persist` alike.
         const modelLines = async (text: string) => {
            const pkg = await packages.create({ "m.malloy": text });
            const plan = await compilePackageBuildPlan(pkg);
            return plan.modelGateLines?.nearMiss ?? [];
         };
         for (const [text, lines] of [
            [
               '## query_metadata.team=42 query_metadata.team=42\nsource: o is duckdb.sql("SELECT 1 AS a")\n',
               [TEAM(1)],
            ],
            [
               '## query_metadata.team=42 query_metadata.note=" query_metadata.team=1"\nsource: o is duckdb.sql("SELECT 1 AS a")\n',
               [TEAM(1)],
            ],
            [
               '## query_metadata.team = 42\n## query_metadata.team="ok"\nsource: o is duckdb.sql("SELECT 1 AS a")\n',
               [],
            ],
            [
               '##! experimental.persistence\n#@ persist query_metadata.team=42 query_metadata.team=42\nsource: o is duckdb.sql("SELECT 1 AS a") -> { select: a }\n',
               [TEAM(2)],
            ],
            [
               '##! experimental.persistence\n#@ persist query_metadata { team=42 }\n#@ query_metadata.team="ok"\nsource: o is duckdb.sql("SELECT 1 AS a") -> { select: a }\n',
               [],
            ],
         ] as const) {
            expect([text, await modelLines(text)]).toEqual([text, [...lines]]);
         }
      } finally {
         restore();
         await packages.cleanup();
      }
   }, 60_000);

   it("still reads a quoted or bare-word value as the string it is", async () => {
      expect(
         materializeRefusal(
            'query_metadata.cost_center="42" query_metadata.tier=gold',
         ),
      ).toBeUndefined();
      const s = await scan(
         '#(extract) into="credible.orders" query_metadata.cost_center="42" query_metadata.tier=gold',
      );
      expect(s.findings).toEqual([]);
      expect(s.declarations[0].queryMetadata).toEqual({
         cost_center: "42",
         tier: "gold",
      });
   });

   it("names the property in effect on #(extract), at its own line, across notes and within one", async () => {
      for (const [notes, line] of [
         [
            '#(extract) into="credible.orders" query_metadata.cost_center=42\n#(extract) query_metadata.cost_center="ok" query_metadata.dept=@true',
            1,
         ],
         [
            '#(extract) into="credible.orders" query_metadata.cost_center=42 query_metadata.cost_center="ok" query_metadata.dept=@true',
            0,
         ],
      ] as const) {
         const s = await scan(notes);
         expect([
            notes,
            s.findings.map((f) => [f.code, f.line, f.message]),
         ]).toEqual([
            notes,
            [
               [
                  "query-metadata-invalid",
                  line,
                  '#(extract) on orders: `query_metadata.dept` must be a plain name with a string value; write `query_metadata.dept="true"`',
               ],
            ],
         ]);
      }
   });

   it("places a typed #(extract) value at the note that writes the value in effect, read as MOTLY reads it", async () => {
      const team = (line: number, value: string) => [
         "query-metadata-invalid",
         line,
         `#(extract) on orders: \`query_metadata.team\` must be a plain name with a string value; write \`query_metadata.team=${value}\``,
      ];
      for (const [notes, findings] of [
         // Set again typed in a later note: the later one.
         [
            '#(extract) into="credible.orders" query_metadata.team=42\n#(extract) query_metadata.team=@true',
            [team(1, '"true"')],
         ],
         // The same typed value twice.
         [
            '#(extract) into="credible.orders" query_metadata.team=42 query_metadata.team=42',
            [team(0, '"42"')],
         ],
         // A string holding an assignment's text sets nothing.
         [
            '#(extract) into="credible.orders" query_metadata.team=42 query_metadata.note=" query_metadata.team=1"',
            [team(0, '"42"')],
         ],
         // …in a later note either: a search of each note's text would
         // place it there.
         [
            '#(extract) into="credible.orders" query_metadata.team=42\n#(extract) query_metadata.note=" query_metadata.team=@true"',
            [team(0, '"42"')],
         ],
         // The block form in a later note writes the value in effect.
         [
            '#(extract) into="credible.orders" query_metadata.team="ok"\n#(extract) query_metadata { team=42 }',
            [team(1, '"42"')],
         ],
         // Deleted, then set again typed: MOTLY keeps the deletion.
         [
            '#(extract) into="credible.orders" query_metadata.team=42 -query_metadata.team query_metadata.team=@true',
            [],
         ],
         // Spaced and block forms, set again to a string: nothing.
         [
            '#(extract) into="credible.orders" query_metadata.team = 42\n#(extract) query_metadata.team="ok"',
            [],
         ],
         [
            '#(extract) into="credible.orders" query_metadata { team=42 } query_metadata.team="ok"',
            [],
         ],
         [
            '#(extract) into="credible.orders" query_metadata.team=42\n#(extract) query_metadata { team="ok" }',
            [],
         ],
      ] as const) {
         const s = await scan(notes);
         expect([
            notes,
            s.findings.map((f) => [f.code, f.line, f.message]),
         ]).toEqual([notes, findings.map((f) => [...f])]);
      }
   }, 60_000);

   it("names the problem in a retired storage= declaration's refusal", async () => {
      for (const note of [
         '#(materialize) storage="lake" query_metadata.cost_center=42',
         '#(materialize) storage="lake" query_metadata.since=@2024-01-01',
      ]) {
         const s = await scan(note);
         expect(s.declarations).toEqual([]);
         const property = /query_metadata\.(\w+)/.exec(note)![1];
         expect(s.findings.map((f) => f.code)).toEqual(["storage-retired"]);
         expect(s.findings[0].message).toContain(
            `\`query_metadata.${property}\` must be a plain name with a string value`,
         );
      }
   });
});
