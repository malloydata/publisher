// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Notes an author may take for protection and Publisher does not read: words
 * that sound like an access rule, and near misses of the routes that govern
 * access or classification. One about access fails the load, a published
 * version's too, with the code `annotation-access-near-miss`; one about
 * classification warns, with that code second in its `codes`.
 */

import { afterAll, afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { ACCESS_NOTE_TABLE } from "../../test_helpers/access_note_table";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   editDistance,
   foldRouteName,
   isGovernanceRoute,
   PUBLISHER_ROUTES,
   type AnnotationFinding,
} from "../core/annotations/annotation_reader";
import { ceilingRefusal } from "../governance/classification";
import { parsePackageName } from "../core/identity";
import { Environment } from "../environment/environment";
import {
   ANNOTATION_ACCESS_NEAR_MISS_CODE,
   ANNOTATION_NEAR_MISS_CODE,
   annotationNearMisses,
} from "./annotation_near_miss";
import { modelAnnotationFindings } from "./model_annotation_findings";

const scan = (text: string) => annotationNearMisses([{ text }]);

const ACCESS_CODES = [
   ANNOTATION_NEAR_MISS_CODE,
   ANNOTATION_ACCESS_NEAR_MISS_CODE,
];
/** What a finding is: its code, its codes when it has several, its outcome. */
const kind = (f: AnnotationFinding) => [f.code, f.codes, f.outcome];
/** The kind of a note about access: it fails the load. */
const REFUSED = [ANNOTATION_ACCESS_NEAR_MISS_CODE, undefined, "malformed"];
/** The kind of a note about classification: it warns, with both codes. */
const WARNS = [ANNOTATION_NEAR_MISS_CODE, ACCESS_CODES, "unservable"];
const kindOf = (note: string) =>
   /#\s?[([]?(clas|carr|sensitive|confidential|pii|phi)/i.test(note)
      ? WARNS
      : REFUSED;
/** That a warning says what comes of it, and a refusal promises nothing. */
const expectMessage = (found: AnnotationFinding, note: string) =>
   kindOf(note) === WARNS
      ? expect(found.message).toContain(EVERY_LOAD)
      : expect(found.message).not.toMatch(/0\.3[123]\.0/);
const EVERY_LOAD =
   "0.33.0 fails the load on it, versions already published included";
const newPublish = (release: string) =>
   `${release} refuses a new publish with it, and a version already published keeps loading, with this warning`;

/** Each word, and every annotation (or file) its warning names. */
const WORDS: [string, string[]][] = [
   ["classify", ["#(classification)"]],
   ["classified", ["#(classification)"]],
   ["sensitive", ["#(classification)"]],
   ["confidential", ["#(classification)"]],
   ["pii", ["#(classification)"]],
   ["phi", ["#(classification)"]],
   ["auth", ["#(authorize)"]],
   ["authz", ["#(authorize)"]],
   ["authorization", ["#(authorize)"]],
   ["authorized", ["#(authorize)"]],
   ["permission", ["#(authorize)"]],
   ["permissions", ["#(authorize)"]],
   ["row_filter", ["#(access_filter)"]],
   ["row_access", ["#(access_filter)"]],
   ["row_level_security", ["#(access_filter)"]],
   ["rls", ["#(access_filter)"]],
   ["access", ["#(authorize)", "#(access_filter)"]],
   ["allow", ["#(authorize)", "#(access_filter)"]],
   ["deny", ["#(authorize)", "#(access_filter)"]],
   ["restrict", ["#(authorize)", "#(access_filter)"]],
   ["restricted", ["#(authorize)", "#(access_filter)"]],
   ["security", ["#(authorize)", "#(access_filter)", "#(classification)"]],
   ["protected", ["#(authorize)", "#(access_filter)", "#(classification)"]],
   ["secured", ["#(secure)", "#(authorize)", "#(access_filter)"]],
   ["private", ["index.malloy", "#(authorize)"]],
   ["mask", ["#(classification)", "#(carries)"]],
   ["masked", ["#(classification)", "#(carries)"]],
   ["redact", ["#(classification)", "#(carries)"]],
];

describe("a word that sounds like an access rule", () => {
   for (const [word, names] of WORDS) {
      for (const text of [`#(${word})`, `##(${word})`]) {
         it(`${text} ${kindOf(text) === WARNS ? "warns" : "is refused"}, naming ${names.join(" and ")}`, () => {
            const findings = scan(text);
            expect(findings).toHaveLength(1);
            expect(kind(findings[0])).toEqual(kindOf(text));
            expectMessage(findings[0], text);
            for (const name of names) {
               expect(findings[0].rewrite).toContain(`${name}\``);
            }
            expect(findings[0].rewrite).toContain(`\`#(acme/${word})\``);
         });
      }

      it(`#(acme/${word}) is another tool's, and is left alone`, () => {
         for (const text of [
            `#(acme/${word}) x`,
            `##(acme/${word})`,
            `#(${word}/acme) x`,
            `#(acme.${word})`,
            `#(acme:${word})`,
         ]) {
            expect(scan(text)).toEqual([]);
         }
      });
   }

   it("is found in any case or spacing, with a payload or without", () => {
      for (const text of [
         "#(Private)",
         "#(ROW-FILTER) region = $REGION",
         "#(rowFilter)",
         "#( mask )",
         "# (mask) ssn",
         "## (private)",
         "#[private]",
         "#(private)x",
         '#(sensitive "ssn")',
         "#|(private)\nnot for agents\n",
      ]) {
         expect({ text, found: scan(text).map(kind) }).toEqual({
            text,
            found: [kindOf(text)],
         });
      }
   });

   it("is no route and no tag Publisher owns, and its bare tag is left alone", () => {
      const owned = [
         ...Object.keys(PUBLISHER_ROUTES),
         ...Object.keys(PUBLISHER_ROUTES[""].ownedTags ?? {}),
      ].map(foldRouteName);
      for (const [word] of WORDS) {
         expect(owned).not.toContain(foldRouteName(word));
         expect(scan(`# ${word}`)).toEqual([]);
         expect(scan(`# ${word}=1`)).toEqual([]);
      }
   });

   it("leaves a render tag and a longer name alone", () => {
      for (const text of [
         "# private",
         "# mask=1",
         "# { private }",
         "# {private=1}",
         "#(private_label) x",
         "#(masking) x",
         "#(hidden)",
         "#(internal)",
         "#(class) x",
      ]) {
         expect(scan(text)).toEqual([]);
      }
   });
});

describe("a near miss", () => {
   it("of a route that governs access or classification carries the access code", () => {
      for (const [text, route] of [
         ["#(authorizes) x", "authorize"],
         ["#(access_filters) x", "access_filter"],
         ["#(secures)", "secure"],
         ["#(SECURE)", "secure"],
         ["#(secure)x", "secure"],
         ['#(clasification) "phi.x"', "classification"],
         ['# (classification) "phi.x"', "classification"],
         ['#(carry) ["none"]', "carries"],
      ] as const) {
         const findings = scan(text);
         expect(findings).toHaveLength(1);
         expect(findings[0].route).toBe(route);
         expect(kind(findings[0])).toEqual(kindOf(text));
         expectMessage(findings[0], text);
      }
   });

   it("of `secure` is one slip away, and in brackets unless it is the word itself", () => {
      for (const text of [
         "#(secur)",
         "#(scure)",
         "#(secrue)",
         "#(secuer)",
         "# (secur)",
         "##(secur)",
         "#secure",
         "#Secure",
      ]) {
         expect({
            text,
            found: scan(text).map((f) => [f.route, f.code, f.outcome]),
         }).toEqual({
            text,
            found: [["secure", ANNOTATION_ACCESS_NEAR_MISS_CODE, "malformed"]],
         });
      }
   });

   it("is not another tool's ordinary word, which loads", () => {
      for (const word of ["score", "secret", "sure", "cure", "scare"]) {
         for (const text of [
            `#(${word}) x`,
            `# (${word}) x`,
            `##(${word}) x`,
         ]) {
            expect({ text, found: scan(text) }).toEqual({ text, found: [] });
         }
      }
      // Malloy cannot route these, whatever the word: a warning.
      for (const text of ["#score", "#sure", "#secret", "#secured"]) {
         expect({
            text,
            found: scan(text).map((f) => [f.code, f.outcome]),
         }).toEqual({
            text,
            found: [["annotation-malformed-route", "unservable"]],
         });
      }
   });

   it("fails the load on exactly what 0.30.x warned of", () => {
      const does = (text: string) => {
         const access = scan(text).filter((f) =>
            [f.code, ...(f.codes ?? [])].includes(
               ANNOTATION_ACCESS_NEAR_MISS_CODE,
            ),
         );
         if (access.length === 0) return "other";
         return access.some((f) => f.outcome === "malformed")
            ? "refused"
            : "classification";
      };
      for (const [kind, notes] of Object.entries(ACCESS_NOTE_TABLE)) {
         for (const text of notes) {
            expect([text, does(text)]).toEqual([text, kind]);
         }
      }
   });

   it("of any other route does not, and says a published version keeps loading", () => {
      for (const text of ["#(docs) x", "#(db_meta) description=x", "#(dbtt)"]) {
         const [finding, ...rest] = scan(text);
         expect(rest).toEqual([]);
         expect(finding.code).toBe(ANNOTATION_NEAR_MISS_CODE);
         expect(finding.codes).toBeUndefined();
         expect(finding.message).toContain(newPublish("0.33.0"));
      }
   });

   it("of a materialization route still fails the load, and promises nothing", () => {
      const [finding] = scan('#(materialise) name="t"');
      expect(finding).toMatchObject({
         code: "materialization-near-miss",
         outcome: "malformed",
      });
      expect(finding.message).not.toMatch(/0\.3[123]\.0/);
   });
});

describe("the registry's `governs`", () => {
   it("marks the five routes that govern access or classification", () => {
      const governing = Object.entries(PUBLISHER_ROUTES)
         .filter(([, spec]) => spec.governs !== "none")
         .map(([route, spec]) => [route, spec.governs]);
      expect(governing.sort()).toEqual([
         ["access_filter", "access"],
         ["authorize", "access"],
         ["carries", "classification"],
         ["classification", "classification"],
         ["secure", "access"],
      ]);
   });

   it("is never in doubt: no word is a near miss of a governing route and of another", () => {
      // A near miss is within two edits, so two routes more than four apart
      // share none.
      const routes = Object.keys(PUBLISHER_ROUTES).filter((r) =>
         /^[a-z]/.test(r),
      );
      const close = routes.filter(isGovernanceRoute).flatMap((governing) =>
         routes
            .filter((other) => !isGovernanceRoute(other))
            .filter(
               (other) =>
                  editDistance(
                     foldRouteName(governing),
                     foldRouteName(other),
                  ) <= 4,
            )
            .map((other) => [governing, other]),
      );
      expect(close).toEqual([]);
   });
});

describe("on a query's output", () => {
   const duckdb = new DuckDBConnection("duckdb");
   afterAll(async () => {
      await duckdb.close();
   });

   async function modelDef(model: string) {
      const url = testFileURL("m.malloy");
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(new Map([[url, model]])),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      });
      const model_ = await runtime.loadModel(new URL(url)).getModel();
      return model_._modelDef;
   }
   const findings = async (model: string) => [
      ...modelAnnotationFindings(await modelDef(model)),
   ];

   const RAW = 'duckdb.sql("SELECT 1 AS a")';
   const shapes: [string, (note: string) => string][] = [
      [
         "a source's output",
         (note) =>
            `source: s is ${RAW} -> {\n  group_by:\n    ${note}\n    b is a\n}\n`,
      ],
      [
         "a source's earlier stage",
         (note) =>
            `source: s is ${RAW} -> {\n  group_by:\n    ${note}\n    b is a\n} -> { group_by: b }\n`,
      ],
      [
         "a named query's output",
         (note) =>
            `query: q is ${RAW} -> {\n  group_by:\n    ${note}\n    b is a\n}\n`,
      ],
      [
         "a view's output",
         (note) =>
            `source: s is ${RAW} extend {\n  view: v is {\n    group_by:\n      ${note}\n      b is a\n  }\n}\n`,
      ],
      [
         "a view's earlier stage",
         (note) =>
            `source: s is ${RAW} extend {\n  view: v is {\n    group_by:\n      ${note}\n      b is a\n  } -> { group_by: b }\n}\n`,
      ],
      [
         "a nested view's output",
         (note) =>
            `source: s is ${RAW} extend {\n  view: v is {\n    nest: n is {\n      group_by:\n        ${note}\n        b is a\n    }\n  }\n}\n`,
      ],
   ];
   for (const [where, model] of shapes) {
      for (const note of [
         '#(clasification) "phi.x"',
         '#(carry) ["none"]',
         "#(secures)",
         "#(authorizes) x",
         "#(access_filters) x",
         "#(private)",
      ]) {
         it(`${note} on ${where} ${kindOf(note) === WARNS ? "warns" : "is refused"}`, async () => {
            const found = await findings(model(note));
            expect(found.map(kind)).toEqual([kindOf(note)]);
            expectMessage(found[0], note);
         });
      }
   }

   it("every listed word in a view's stage is reported", async () => {
      for (const [word] of WORDS) {
         const found = await findings(shapes[3][1](`#(${word})`));
         expect({ word, found: found.map(kind) }).toEqual({
            word,
            found: [kindOf(`#(${word})`)],
         });
         expect(await findings(shapes[3][1](`#(acme/${word})`))).toEqual([]);
      }
   });

   it("says where the route goes when it is not read there", async () => {
      const [, , [, onQuery], [, onView]] = shapes;
      for (const [model, note, rewrite] of [
         [onQuery, '#(clasification) "x"', "write `#(classification)`"],
         [
            onView,
            '#(clasification) "x"',
            "write `#(classification)` on the field it classifies, in the source, or remove it",
         ],
         [
            onView,
            '#(Classification) "x"',
            "write `#(classification)` on the field it classifies, in the source, or remove it",
         ],
         [
            onView,
            '#(carry) ["x"]',
            "write `#(carries)` on a source or a join, or remove it",
         ],
         [onView, "#(secures)", "write `#(secure)` on a given, or remove it"],
      ] as const) {
         const [finding] = await findings(model(note));
         expect(finding.rewrite).toBe(rewrite);
      }
   });

   it.each([
      ["a named query", 2],
      ["a view", 3],
   ])(
      "a misspelled gate on the output of %s is refused, saying to move it",
      async (_where, shape) => {
         for (const [note, route] of [
            ["#(authorise) a = 1", "authorize"],
            ["#(acess_filter) a = 1", "access_filter"],
         ]) {
            const found = await findings(shapes[shape][1](note));
            expect(found.map(kind)).toEqual([REFUSED]);
            expectMessage(found[0], note);
            expect(found[0].rewrite).toBe(
               `write \`#(${route})\` on a source, or remove it`,
            );
         }
      },
   );

   const S = `source: s is ${RAW} extend {\n  primary_key: a\n  view: v is { group_by: a }\n}\n`;
   const dim = (note: string) => `\n  ${note}\n  dimension: b is a\n`;
   const runs: [string, (note: string) => string][] = [
      ["before a run:", (note) => `${note}\nrun: s -> v\n`],
      ["after its keyword", (note) => `run:\n  ${note}\n  s -> v\n`],
      [
         "in its stage, before a statement",
         (note) => `run: s -> {\n  ${note}\n  group_by: a\n}\n`,
      ],
      [
         "in its stage, on a field",
         (note) => `run: s -> {\n  group_by:\n    ${note}\n    b is a\n}\n`,
      ],
      [
         "in its second stage",
         (note) => `run: s -> v -> {\n  select:\n    ${note}\n    b is a\n}\n`,
      ],
      [
         "in a view nested in it",
         (note) =>
            `run: s -> { nest: n is {\n  group_by:\n    ${note}\n    b is a\n} }\n`,
      ],
      [
         "on a nested view",
         (note) => `run: s -> {\n  ${note}\n  nest: n is { group_by: a }\n}\n`,
      ],
      [
         "in a refinement of a view it runs",
         (note) =>
            `run: s -> v + {\n  aggregate:\n    ${note}\n    c is count()\n}\n`,
      ],
      [
         "in the query it runs on",
         (note) =>
            `run: (s -> {\n  group_by:\n    ${note}\n    b is a\n}) -> { group_by: b }\n`,
      ],
   ];
   for (const [where, model] of runs) {
      it(`${where}, a listed word or a near miss is reported once`, async () => {
         for (const [note, rewrite] of [
            ["#(private)", undefined],
            [
               '#(clasification) "x"',
               "write `#(classification)` on the field it classifies, in the source, or remove it",
            ],
            [
               '#(Classification) "x"',
               "write `#(classification)` on the field it classifies, in the source, or remove it",
            ],
            ["#(secures)", "write `#(secure)` on a given, or remove it"],
            [
               "#(authorise) a = 1",
               "write `#(authorize)` on a source, or remove it",
            ],
         ] as const) {
            const found = await findings(S + model(note));
            expect({
               note,
               found: found.map(kind),
            }).toEqual({ note, found: [kindOf(note)] });
            expectMessage(found[0], note);
            if (rewrite) expect(found[0].rewrite).toBe(rewrite);
         }
         expect(await findings(S + model("#(docs) x"))).toEqual([]);
         expect(await findings(S + model("#(acme/private)"))).toEqual([]);
      });

      it(`${where}, a gate spelled right is refused as before`, async () => {
         const found = await findings(S + model("#(authorize) a = 1"));
         expect(found.map((f) => [f.code, f.codes, f.outcome])).toEqual([
            ["authorize-invalid", undefined, "malformed"],
         ]);
      });
   }

   it("says where before a run: and in its stage", async () => {
      const [before] = await findings(S + runs[0][1]("#(secures)"));
      expect(before.message).toContain(
         "is not read as `#(secure)`, and is written before a `run:` statement, where `#(secure)` is not read, so it does nothing",
      );
      const [stage] = await findings(S + runs[2][1]("#(secures)"));
      expect(stage.message).toContain(
         "is written in a query stage (before `group_by:`), where",
      );
   });

   // The parts of a query the walk of declarations does not reach.
   const inside: [string, (note: string) => string][] = [
      [
         "the source a run: extends",
         (note) => `${S}run: s extend {${dim(note)}} -> { group_by: b }\n`,
      ],
      [
         "a view in the source a run: extends",
         (note) =>
            `${S}run: s extend { view: w is {\n  ${note}\n  group_by: a\n} } -> w\n`,
      ],
      [
         "a run:'s stage's extend:",
         (note) => `${S}run: s -> { extend: {${dim(note)}} group_by: b }\n`,
      ],
      [
         "a view's stage's extend:",
         (note) =>
            `${S}source: t is s extend { view: w is { extend: {${dim(note)}} group_by: b } }\n`,
      ],
      [
         "a named query's stage's extend:",
         (note) =>
            `${S}query: q is s -> { extend: {${dim(note)}} group_by: b }\n`,
      ],
      [
         "a join in a stage's extend:",
         (note) =>
            `${S}run: s -> { extend: { join_one: j is s extend {${dim(note)}} with a } group_by: a }\n`,
      ],
      [
         "the source a joined query extends",
         (note) =>
            `${S}source: t is s extend { join_one: j is (s extend {${dim(note)}} -> { group_by: b }) on j.b = a }\n`,
      ],
      [
         "the source a query extends, in a file with no source",
         (note) =>
            `query: q is ${RAW} extend {${dim(note)}} -> { group_by: b }\n`,
      ],
   ];
   for (const [where, model] of inside) {
      it(`on ${where}, a listed word or a near miss is reported once`, async () => {
         for (const note of [
            "#(private)",
            '#(clasification) "x"',
            "#(authorise) a = 1",
         ]) {
            const found = await findings(model(note));
            expect({
               note,
               found: found.map(kind),
            }).toEqual({ note, found: [kindOf(note)] });
         }
         expect(await findings(model("#(docs) x"))).toEqual([]);
      });
   }

   const HOMES = {
      secure: "a given",
      authorize: "a source",
      access_filter: "a source",
      carries: "a source or a join",
      classification: "the field it classifies, in the source",
   } as const;

   for (const [where, model] of runs) {
      it(`${where}, #(secure) spelled right is refused and #(carries) warns, saying where it goes`, async () => {
         for (const [note, route] of [
            ["#(secure)", "secure"],
            ['#(carries) ["none"]', "carries"],
         ] as const) {
            const found = await findings(S + model(note));
            expect(found.map((f) => [...kind(f), f.rewrite])).toEqual([
               [...kindOf(note), `write it on ${HOMES[route]}, or remove it`],
            ]);
            expect(found[0].message).toContain(
               "where it is not read, so it does nothing",
            );
            expectMessage(found[0], note);
         }
      });
   }

   it("on a view's or a named query's output, #(secure) is refused and #(carries) warns", async () => {
      for (const shape of [2, 3]) {
         for (const note of ["#(secure)", '#(carries) ["none"]']) {
            const found = await findings(shapes[shape][1](note));
            expect(found.map(kind)).toEqual([kindOf(note)]);
         }
      }
   });

   for (const [where, model] of inside.filter(
      // A gate in the view a run: runs is refused, as the runs above.
      ([where]) => where !== "a view in the source a run: extends",
   )) {
      it(`on ${where}, a gate or #(secure) spelled right is refused, and a near miss says where it goes`, async () => {
         for (const [note, route] of [
            ["#(authorize) a = 1", "authorize"],
            ["#(access_filter) a = 1", "access_filter"],
            ["#(secure)", "secure"],
         ] as const) {
            const found = await findings(model(note));
            expect(found.map((f) => [...kind(f), f.rewrite])).toEqual([
               [...REFUSED, `write it on ${HOMES[route]}, or remove it`],
            ]);
         }
         for (const [note, route] of [
            ["#(authorizes) a = 1", "authorize"],
            ["#(secures)", "secure"],
            ["#(Secure)", "secure"],
            ['#(carry) ["none"]', "carries"],
         ] as const) {
            const [found] = await findings(model(note));
            expect(found.message).toContain(
               `where \`#(${route})\` is not read, so it does nothing`,
            );
            expect(found.rewrite).toBe(
               `write \`#(${route})\` on ${HOMES[route]}, or remove it`,
            );
         }
      });

      it(`on ${where}, #(classification) is read, and does not warn`, async () => {
         expect(await findings(model('#(classification) "phi.x"'))).toEqual([]);
         const [near] = await findings(model('#(clasification) "phi.x"'));
         expect(near.rewrite).toBe("write `#(classification)`");
      });
   }

   it("#(classification) in a query's extend is what a #(carries) is held to", async () => {
      const refusal = async (note: string) => {
         const def = await modelDef(
            `source: s0 is ${RAW} extend {\n  #(classification) "none"\n  dimension: c is a\n}\n` +
               `#(carries) ["none"]\nsource: s is s0 extend {}\n` +
               `run: s extend {\n  ${note}\n  dimension: b is c\n} -> { group_by: b }\n`,
         );
         return ceilingRefusal(def, def.queryList.at(-1));
      };
      expect(await refusal("# label=x")).toBeUndefined();
      expect(await refusal('#(classification) "phi.x"')).toContain("phi.x");
   });

   it("on a join in a query's extend, #(carries) is read, and does not warn", async () => {
      expect(
         await findings(
            `${S}run: s extend {\n  #(carries) ["none"]\n  join_one: j is s with a\n} -> { group_by: a }\n`,
         ),
      ).toEqual([]);
   });

   it("on a join declared inside a query, #(classification) warns in either spelling", async () => {
      const join = (note: string) =>
         `extend {\n  ${note}\n  join_one: j is s with a\n}`;
      for (const model of [
         (note: string) => `${S}run: s ${join(note)} -> { group_by: a }\n`,
         (note: string) =>
            `${S}run: s -> {\n  extend: {\n    ${note}\n    join_one: j is s with a\n  }\n  group_by: a\n}\n`,
         (note: string) =>
            `${S}source: t is s extend {\n  join_one: k is s ${join(note)} -> { group_by: a } with a\n}\n`,
      ]) {
         const exact = await findings(model('#(classification) "phi.x"'));
         expect(exact.map((f) => [f.codes, f.outcome])).toEqual([
            [ACCESS_CODES, "unservable"],
         ]);
         expect(exact[0].rewrite).toContain("the field it classifies");
         const loose = await findings(model('#(Classification) "phi.x"'));
         expect(loose.map((f) => f.codes)).toEqual([ACCESS_CODES]);
         expect(loose[0].message).not.toContain("fails closed");
         expect(loose[0].rewrite).toContain("the field it classifies");
      }
   });

   describe("on a `type:`", () => {
      const V = "##! experimental { virtual_source }\n";
      const type = (note: string) =>
         `${V}${note}\ntype: t is { a :: number }\n`;
      const field = (note: string) =>
         `${V}type: t is {\n  ${note}\n  a :: number\n}\n`;
      const OVER = "source: s is duckdb.virtual('t')::t\n";

      it("a route or a word is reported, on the type and on its fields", async () => {
         for (const [where, model] of [
            ["on a `type:`", type],
            ["on a field of a `type:`", field],
         ] as const) {
            for (const [note, route] of [
               ["#(authorize) false", "authorize"],
               ["#(access_filter) a in $L", "access_filter"],
               ["#(secure)", "secure"],
               ['#(carries) ["none"]', "carries"],
            ] as const) {
               const found = await findings(model(note));
               expect(found.map((f) => [...kind(f), f.rewrite])).toEqual([
                  [
                     ...kindOf(note),
                     `write it on ${HOMES[route]}, or remove it`,
                  ],
               ]);
               expect(found[0].message).toContain(`is written ${where}`);
            }
            for (const note of ["#(private)", '#(clasification) "x"']) {
               const found = await findings(model(note));
               expect(found.map(kind)).toEqual([kindOf(note)]);
            }
         }
         const found = await findings(type('#(classification) "phi.x"'));
         expect(found.map((f) => f.codes)).toEqual([ACCESS_CODES]);
      });

      it("a field's #(classification) is read on a source over the type, and does not warn", async () => {
         const model = `${field('#(classification) "phi.x"')}#(carries) ["none"]\n${OVER}run: s -> { group_by: a }\n`;
         expect(await findings(model)).toEqual([]);
         const def = await modelDef(model);
         expect(ceilingRefusal(def, def.queryList.at(-1))).toContain("phi.x");
      });

      it("a field's note is judged once, on the source this file writes over the type", async () => {
         const word = await findings(`${field("#(private)")}${OVER}`);
         expect(word.map((f) => [...kind(f), f.subject])).toEqual([
            [...REFUSED, "s.a"],
         ]);
         const misplaced = await findings(`${field("#(secure)")}${OVER}`);
         expect(misplaced.map((f) => [f.code, f.outcome])).toEqual([
            ["secure-invalid", "malformed"],
         ]);
      });
   });

   it("in a view inside a query's extend, a route is reported whether a run: runs it or none does", async () => {
      const query = (note: string) =>
         `query: q is ${RAW} extend {\n  view: x is {\n    ${note}\n    group_by: a\n  }\n} -> { group_by: a }\n`;
      for (const [note, code] of [
         ["#(authorize) a = 1", "authorize-invalid"],
         ["#(access_filter) a = 1", "access-filter-invalid"],
         ['#(classification) "phi.x"', "classification-invalid"],
      ]) {
         const ran = await findings(`${query(note)}run: q + { nest: x }\n`);
         expect(ran.map((f) => [f.code, f.codes, f.outcome])).toEqual([
            [code, undefined, "malformed"],
         ]);
         const unran = await findings(query(note));
         expect(unran.map(kind)).toEqual([kindOf(note)]);
      }
   });

   it("a loose spelling where the route is not read does not say it fails closed", async () => {
      for (const model of [shapes[3][1], runs[0][1]]) {
         const [found] = await findings(
            S.replace("source: s is", "source: u is") +
               model("#(Secure)").replace("run: s", "run: u"),
         );
         expect(found.message).not.toContain("fails closed");
         expect(found.rewrite).toBe(
            "write `#(secure)` on a given, or remove it",
         );
      }
   });

   it("a misspelled gate on a given or in a join's extend is refused", async () => {
      for (const model of [
         `##! experimental { givens }\n#(authorise) a = 1\ngiven: G :: string is 'x'\n`,
         `${S}source: t is s extend { join_one: j is s extend {${dim("#(authorise) a = 1")}} with a }\n`,
      ]) {
         const found = await findings(model);
         expect(found.map((f) => [...kind(f), f.rewrite])).toEqual([
            [...REFUSED, "write `#(authorize)` on a source, or remove it"],
         ]);
      }
   });

   it("a note on what a run: reuses is reported once, on its declaration", async () => {
      for (const model of [
         `${S}query: q is s -> {\n  group_by:\n    #(private)\n    b is a\n}\nrun: q\nrun: q\n`,
         `${S}#(private)\nquery: q is s -> v\nrun: q\n`,
         `${S}source: t is s extend {${dim("#(private)")}}\nrun: t extend { dimension: c is 1 } -> { group_by: b }\n`,
      ]) {
         const found = await findings(model);
         expect(found.map(kind)).toEqual([REFUSED]);
         expect(found[0].subject).toBeDefined();
      }
   });

   it("a near miss of any other route there still does not warn", async () => {
      expect(await findings(shapes[2][1]("#(docs) x"))).toEqual([]);
      expect(await findings(shapes[3][1]("#(docs) x"))).toEqual([]);
   });
});

describe("a loaded package", () => {
   const dirs: string[] = [];
   afterEach(() => {
      for (const dir of dirs.splice(0)) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   async function load(
      model: string,
      files: Readonly<Record<string, string>> = {},
   ) {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "access-words-"));
      dirs.push(root);
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath, { recursive: true });
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": model, ...files },
         { manifest: { name: "pkg", version: "1.0.0" } },
      );
      const env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      return pkg.getPackageMetadata().warnings ?? [];
   }
   const RAW = 'source: raw is duckdb.sql("SELECT 1 AS a")\n';

   /** The lines of the refused load that carry the access code. */
   async function refusals(
      model: string,
      files: Readonly<Record<string, string>> = {},
   ) {
      const error = await load(model, files).then(
         () => undefined,
         (e: Error) => e,
      );
      expect(error).toBeInstanceOf(Error);
      return error!.message
         .split("\n")
         .filter((line) => line.includes(ANNOTATION_ACCESS_NEAR_MISS_CODE));
   }

   it("is refused for each word, naming its line, the word and what to write", async () => {
      const lines = await refusals(
         `##(restricted)\n${RAW}#(private)\nsource: s is raw\n`,
      );
      expect(lines).toHaveLength(2);
      expect(lines[0]).toContain("model.malloy line 1: `##(restricted)`");
      expect(lines[0]).toContain("use `#(authorize)` on a source");
      expect(lines[1]).toContain("model.malloy line 3: `#(private)`");
      expect(lines[1]).toContain("use the package's `index.malloy`");
   });

   it("still loads with a word or a near miss about classification", async () => {
      const warnings = await load(
         `##(pii)\n${RAW}#(carry) ["none"]\nsource: s is raw\n`,
      );
      expect(
         warnings
            .filter((w) => w.code === ANNOTATION_NEAR_MISS_CODE)
            .map((w) => [w.subject, w.codes, w.severity]),
      ).toEqual([
         [undefined, ACCESS_CODES, "warn"],
         ["s", ACCESS_CODES, "warn"],
      ]);
   });

   it("gives #(agent-hidden) both its codes, and says what 0.32.0 does", async () => {
      const warnings = await load(`${RAW}#(agent-hidden)\nsource: s is raw\n`);
      const [warning] = warnings.filter(
         (w) => w.code === "deprecated-agent-hidden",
      );
      expect(warning?.codes).toEqual([
         "deprecated-agent-hidden",
         "agent-hidden-deprecated",
      ]);
      expect(warning?.message).toContain(newPublish("0.32.0"));
   });

   it("is refused for an access near miss in a view's stage", async () => {
      const lines = await refusals(
         `${RAW}source: s is raw extend {\n  view: v is {\n    group_by:\n      #(authorise) a = 1\n      b is a\n  }\n}\n`,
      );
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("line 5: `#(authorise) a = 1`");
      expect(lines[0]).toContain("write `#(authorize)` on a source");
   });

   it("is refused for the notes on a notebook's run: statements, every cell's", async () => {
      const lines = await refusals(`${RAW}source: s is raw\n`, {
         "book.malloynb": `>>>malloy
import "model.malloy"
>>>malloy
#(private)
run: s -> { group_by: a }
>>>malloy
run: s -> {
  #(authorise) a = 1
  group_by: a
}
>>>malloy
#(secure)
run: s -> { group_by: a }
>>>malloy
run: s -> { group_by: a }
`,
      });
      expect(
         lines.map((line) => /book\.malloynb line \d+/.exec(line)?.[0]),
      ).toEqual([
         "book.malloynb line 4",
         "book.malloynb line 8",
         "book.malloynb line 12",
      ]);
   });

   it("still loads with an access rule inside other annotations, and names its line", async () => {
      const rule = "#(doc) Orders. #(authorize) false";
      const warnings = await load(
         `${RAW}${rule}\nsource: s is raw\nsource: t is raw\n`,
         {
            "book.malloynb": `>>>malloy
import "model.malloy"
>>>malloy
# label="A" #(secure)
run: s -> { group_by: a }
>>>malloy
run: t -> { group_by: a }
`,
         },
      );
      expect(
         warnings
            .filter((w) => w.code === "annotation-rule-in-text")
            .map((w) => [
               w.model,
               w.severity,
               /line \d+/.exec(w.message ?? "")?.[0],
               w.message?.includes("0.31.0"),
            ]),
      ).toEqual([
         ["book.malloynb", "warn", "line 4", false],
         ["model.malloy", "warn", "line 2", false],
      ]);
   });

   it("is refused for the notes on a model's run: statements", async () => {
      const lines = await refusals(
         `${RAW}source: s is raw\n#(private)\nrun: s extend {\n  #(authorise) a = 1\n  dimension: b is a\n} -> { group_by: b }\n`,
      );
      expect(lines).toHaveLength(2);
   });

   it("still refuses a misspelled gate, with the words beside it or not", async () => {
      for (const note of [
         "#(authorise) a = 1",
         "#(private)\n#(authorise) a = 1",
      ]) {
         await expect(
            load(`${RAW}${note}\nsource: s is raw\n`),
         ).rejects.toThrow("These annotations are never enforced");
      }
   });
});
