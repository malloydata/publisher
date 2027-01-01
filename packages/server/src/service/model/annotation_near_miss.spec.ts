// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import {
   ANNOTATION_MALFORMED_ROUTE_CODE,
   ANNOTATION_ACCESS_NEAR_MISS_CODE,
   ANNOTATION_NEAR_MISS_CODE,
   annotationNearMisses,
   authoredNotes,
} from "./annotation_near_miss";
import {
   collectAuthorizeNearMisses,
   misspelledGateRoute,
} from "../governance/authorize";
import { MATERIALIZATION_NEAR_MISS_CODE } from "../core/annotations/annotation_reader";
import { nearMissLogMessages } from "../compile/compile_source";
import { withSettings } from "../../test_helpers/settings_env";

const MATERIALIZE_ON = { env: {} };

function scan(text: string) {
   return annotationNearMisses([{ text }]);
}

describe("annotationNearMisses", () => {
   const nearMisses: [string, string][] = [
      ['#(clasification) "phi.x"', "#(classification)"],
      ['#(classifications) "phi.x"', "#(classification)"],
      ["#(Doc) Revenue, net of refunds", "#(doc)"],
      ["#(docs) Revenue, net of refunds", "#(doc)"],
      ["#(markdowns) **bold**", "#(markdown)"],
      ['#(caries) ["none"]', "#(carries)"],
      ["# (doc) Revenue", "#(doc)"],
      ["#( doc ) Revenue", "#(doc)"],
      ["#doc Revenue", "#(doc)"],
      ['#@persist name="t"', "#@ persist"],
      ['#persist name="t"', "#@ persist"],
      ['#(classification "phi.x")', "#(classification)"],
      ['# persist name="t"', "#@ persist"],
      ['#(persist) name="t"', "#@ persist"],
      ['#@ persits name="t"', "#@ persist"],
      ['#@ presist name="t"', "#@ persist"],
   ];
   for (const [text, meant] of nearMisses) {
      it(`reads \`${text}\` as an attempt at \`${meant}\``, () => {
         const [finding] = scan(text);
         // A near miss of a materialization route, or of one that governs
         // classification, fails the load; any other only warns.
         expect(finding).toMatchObject(
            meant.startsWith("#@ ")
               ? { code: MATERIALIZATION_NEAR_MISS_CODE, outcome: "malformed" }
               : /carries|classification/.test(meant)
                 ? {
                      code: ANNOTATION_ACCESS_NEAR_MISS_CODE,
                      outcome: "malformed",
                   }
                 : { code: ANNOTATION_NEAR_MISS_CODE, outcome: "unservable" },
         );
         expect(finding?.message).toContain(`did you mean \`${meant}\`?`);
         expect(finding?.rewrite).toStartWith(`write \`${meant}`);
      });
   }

   it("names the exact line to write for a near miss of #(doc), its text kept, and only warns", () => {
      const cases: [string, string][] = [
         ["#(docs) Revenue, net of refunds", "#(doc) Revenue, net of refunds"],
         ['#(doc "Revenue")', "#(doc) Revenue"],
         [
            '#(doc "Net revenue, after refunds")',
            "#(doc) Net revenue, after refunds",
         ],
         ["#(doc 'Revenue')", "#(doc) Revenue"],
         ["# (doc) Revenue", "#(doc) Revenue"],
         ["#( doc ) Revenue", "#(doc) Revenue"],
         [
            '#(doc "Revenue (net) of refunds")',
            "#(doc) Revenue (net) of refunds",
         ],
         ['#(doc="Net revenue")', "#(doc) Net revenue"],
         ['#(doc: "Net revenue")', "#(doc) Net revenue"],
         ["#(doc Net (after tax) revenue)", "#(doc)"],
         ["##(docs) the model", "##(doc) the model"],
         ["#|(docs)\nRevenue\n|#", "#|(doc)"],
         ["#(dbtt) x", "#(pipeline)"],
      ];
      for (const [text, line] of cases) {
         const [finding] = scan(text);
         expect(finding).toMatchObject({
            code: ANNOTATION_NEAR_MISS_CODE,
            outcome: "unservable",
            rewrite: `write \`${line}\``,
         });
      }
   });

   it("fails a bare tag that opens with an owned route's name, with the #(route) rewrite", () => {
      const cases: [string, string, string | null][] = [
         [
            "# doc Revenue, net of refunds",
            "doc-invalid",
            "#(doc) Revenue, net of refunds",
         ],
         [
            '# materialize name="t"',
            "materialize-invalid",
            '#(materialize) name="t"',
         ],
         [
            '## materialize name="t"',
            "materialize-invalid",
            '##(materialize) name="t"',
         ],
         [
            '# extract into="credible.t"',
            "extract-invalid",
            '#(extract) into="credible.t"',
         ],
         ["# rollup grain=[a]", "rollup-invalid", "#(rollup) grain=[a]"],
         [
            '# classification "phi.x"',
            "classification-invalid",
            '#(classification) "phi.x"',
         ],
         ["# index", "index-invalid", "#(index)"],
         ["# secure", "secure-invalid", "#(secure)"],
         ["## markdown prose", "markdown-invalid", "##(markdown) prose"],
         ["## text prose", "markdown-invalid", "##(markdown) prose"],
         ["# index=false", "index-invalid", null],
         ['# doc="Revenue, net"', "doc-invalid", '#(doc) "Revenue, net"'],
         [
            '# materialize { name="t" }',
            "materialize-invalid",
            '#(materialize) name="t"',
         ],
         ["# index.n=1", "index-invalid", "#(index) n=1"],
      ];
      for (const [text, code, rewrite] of cases) {
         const findings = scan(text);
         expect(findings).toHaveLength(1);
         expect(findings[0]).toMatchObject({ code, outcome: "malformed" });
         expect(findings[0]?.rewrite).toBe(
            rewrite === null
               ? `write the route as \`${text.startsWith("##") ? "##" : "#"}(${code.replace(/-invalid$/, "")})\` on its own line`
               : `write \`${rewrite}\``,
         );
      }
   });

   it("fails a bare tag opening with a reserved route word, saying the route is reserved", () => {
      for (const word of ["test", "pipeline", "contract"]) {
         const [finding, ...rest] = scan(`# ${word} unique`);
         expect(rest).toEqual([]);
         expect(finding).toMatchObject({
            code: `${word}-invalid`,
            outcome: "malformed",
            message: `\`# ${word} unique\` uses the reserved route word \`${word}\``,
            rewrite: `write \`#(${word})\` (reserved: Publisher does not read it yet) or rename your tag`,
         });
      }
   });

   it("fails a bare tag opening with a route retired for #(pipeline), with its retired code", () => {
      for (const [word, tool] of [
         ["dbt", "dbt"],
         ["ingest", "dlt"],
      ]) {
         for (const level of ["#", "##"]) {
            const [finding, ...rest] = scan(`${level} ${word} unique`);
            expect(rest).toEqual([]);
            expect(finding).toMatchObject({
               code: `${word}-retired`,
               outcome: "malformed",
               message: `\`${level} ${word} unique\` uses the retired route word \`${word}\``,
            });
            expect(finding?.rewrite).toStartWith(
               `write \`#(pipeline) ${tool}=…\``,
            );
            expect(finding?.rewrite).toEndWith("; or rename your tag");
         }
      }
   });

   it("leaves a bare tag the renderer reads, or one opening with another word, alone", () => {
      for (const text of [
         "# column { width=3 }",
         '# label="Revenue"',
         "# documentation",
         "##| markdown\nProse under a mistyped opener.\n|##",
         "# Doc",
         "# bar_chart",
         '## artifact layout="grid"',
      ]) {
         expect(scan(text)).toEqual([]);
      }
   });

   it("leaves a misspelled gate to the load's refusal, which sees it", () => {
      for (const [text, route] of [
         ["#(authorise) org_id = $ORG", "authorize"],
         ["#(autorize) org_id = $ORG", "authorize"],
         ["# (authorise) org_id = $ORG", "authorize"],
         ["#(acess_filter) org_id = $ORG", "access_filter"],
         ["#(access_filtr) org_id = $ORG", "access_filter"],
      ] as const) {
         expect(scan(text)).toEqual([]);
         expect(misspelledGateRoute(text)).toBe(route);
         expect(collectAuthorizeNearMisses([text], route)).toHaveLength(1);
      }
   });

   it("reports a capitalized directive, which Malloy never plans", () => {
      for (const text of [
         '#@ Persist name="t"',
         '#@ PERSIST name="t"',
         '# Persist name="t"',
      ]) {
         const [finding] = scan(text);
         expect(finding).toMatchObject({
            code: MATERIALIZATION_NEAR_MISS_CODE,
            outcome: "malformed",
         });
         expect(finding?.message).toContain("`#@ persist`");
      }
      expect(scan('#@ persist name="t"')).toEqual([]);
   });

   it("does not read a word that contains a gate's name as a misspelled gate", () => {
      for (const text of [
         "#(authorized) not a gate",
         "#(reauthorize) x",
         "#(unauthorize) x",
         "#(xauthorize) x",
         "#(access_filters) x",
         "#(noaccessfilter) x",
         "#(authorize) org_id = $ORG",
         "#(access_filter) org_id = $ORG",
         "#(author) x",
         "#(acme/authorise) x",
      ]) {
         expect(misspelledGateRoute(text)).toBeUndefined();
      }
   });

   it("leaves the gate spellings the load refuses to that refusal", () => {
      for (const text of [
         "#(AUTHORIZE) org_id = $ORG",
         "# (authorize) org_id = $ORG",
         "#(access-filter) org_id = $ORG",
         "#( authorize ) org_id = $ORG",
      ]) {
         expect(scan(text)).toEqual([]);
      }
      // The refusal still sees each of them, through the shared matcher.
      expect(
         collectAuthorizeNearMisses(
            ["#(AUTHORIZE) org_id = $ORG"],
            "authorize",
         ),
      ).toEqual(["#(AUTHORIZE) org_id = $ORG"]);
   });

   it("with the materialize switch on, reads the v2 routes and catches their near misses", () => {
      withSettings(MATERIALIZE_ON, () => {
         for (const [text, meant] of [
            ['#(materialise) name="t"', "#(materialize)"],
            ['#(Materialize) name="t"', "#(materialize)"],
            ['# (materialize) name="t"', "#(materialize)"],
            ['#(preaggregates) grain=["a"]', "#(rollup)"],
            ['#(pre-aggregate) grain=["a"]', "#(rollup)"],
            ['#(preagregate) grain=["a"]', "#(rollup)"],
            ['#(rollups) grain=["a"]', "#(rollup)"],
            ['#(Rollup) grain=["a"]', "#(rollup)"],
         ]) {
            const [finding] = scan(text);
            expect(finding).toMatchObject({
               code: MATERIALIZATION_NEAR_MISS_CODE,
               outcome: "malformed",
            });
            expect(finding?.message).toContain(`did you mean \`${meant}\`?`);
         }
         expect(scan('#(materialize) name="t"')).toEqual([]);
         expect(scan('#(rollup) grain=["a"]')).toEqual([]);
      });
   });

   it("fails the load once on each retired rollup spelling, with the register's generic rewrite (preaggregate-retired)", () => {
      const rewrite =
         'write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), or remove a `#@ -preaggregate` line';
      for (const text of [
         '#(preaggregate) grain=["a"]',
         '#(preaggregate)grain=["a"]',
         '#@ preaggregate grain="a, b"',
         '#@preaggregate grain="a"',
      ]) {
         const findings = scan(text);
         expect(findings).toHaveLength(1);
         expect(findings[0]).toMatchObject({
            code: "preaggregate-retired",
            outcome: "malformed",
            rewrite,
         });
      }
      // A render tag named for the retired word reaches for #(rollup).
      expect(scan('# preaggregate grain=["a"]')).toMatchObject([
         {
            code: "rollup-invalid",
            outcome: "malformed",
            rewrite: 'write `#(rollup) grain=["a"]`',
         },
      ]);
   });

   it("fails the load on a route Malloy reads with its payload glued on, saying to put a space after it", () => {
      for (const [text, route] of [
         ['#(extract)into="credible.a"', "#(extract)"],
         ['#(materialize)name="t"', "#(materialize)"],
         ['#(rollup)grain=["a"]', "#(rollup)"],
         ['#(column)compare="exact"', "#(column)"],
      ]) {
         expect(scan(text)).toEqual([
            {
               route: route.slice(2, -1),
               outcome: "malformed",
               code: MATERIALIZATION_NEAR_MISS_CODE,
               message: `\`${text}\` is not read: nothing glued to \`${route}\` is, so it does nothing`,
               rewrite: `put a space after \`${route}\``,
            },
         ]);
      }
      // A route whose own reader reads a glued payload stays read.
      expect(scan('#(carries)["none"]')).toEqual([]);
   });

   it("fails the load on a near miss of #(extract), within one edit only", () => {
      for (const text of [
         '#(extrct) into="lake"',
         '#(Extract) into="lake"',
         '# (extract) into="lake"',
         '#(extracts) into="lake"',
      ]) {
         const [finding] = scan(text);
         expect(finding).toMatchObject({
            code: MATERIALIZATION_NEAR_MISS_CODE,
            outcome: "malformed",
         });
         expect(finding?.message).toContain("did you mean `#(extract)`?");
      }
      expect(scan('#(extract) into="lake"')).toEqual([]);
      // Two edits from extract, and words another app may route on: not ours.
      for (const text of ["#(exact)", "#(extra)", "#(retract)", "#(attract)"]) {
         expect(scan(text)).toEqual([]);
      }
   });

   it("fails the load on a near miss of #(column), within one edit and bracketed only", () => {
      for (const text of [
         '#(colum) compare="exact"',
         '#(Column) compare="exact"',
         '#(columns) compare="exact"',
         '# (column) compare="exact"',
         '#( column ) compare="exact"',
      ]) {
         const [finding] = scan(text);
         expect(finding).toMatchObject({
            code: MATERIALIZATION_NEAR_MISS_CODE,
            outcome: "malformed",
         });
         expect(finding?.message).toContain("did you mean `#(column)`?");
      }
      expect(scan('#(column) compare="exact"')).toEqual([]);
      // Two edits from column, and words another app may route on: not ours.
      for (const text of ["#(volume)", "#(colour)", "#(color)", "#(solemn)"]) {
         expect(scan(text)).toEqual([]);
      }
      // The renderer's column tag, and the same with its space dropped, which
      // stays a malformed-prefix warning rather than a failed load.
      expect(scan("# column { width=lg }")).toEqual([]);
      expect(scan("#column { width=lg }")).toEqual([
         expect.objectContaining({
            code: ANNOTATION_MALFORMED_ROUTE_CODE,
            outcome: "unservable",
         }),
      ]);
   });

   it("checks every #(column) note: one key, compare=, and one value, exact", () => {
      expect(scan('#(column) compare="exact"')).toEqual([]);
      expect(scan("#(column)")).toEqual([]);
      const shown = (text: string) =>
         scan(text).map((f) => [f.code, f.outcome, f.message, f.rewrite]);
      expect(shown('#(column) compare="exact" type="string"')).toEqual([
         [
            "column-unknown-key",
            "malformed",
            '`#(column) compare="exact" type="string"`: `type=` is not a key `#(column)` reads, so it does nothing',
            "remove it: #(column) reads only compare=",
         ],
      ]);
      expect(shown('#(column) comapre="exact"')).toEqual([
         [
            "column-unknown-key",
            "malformed",
            '`#(column) comapre="exact"`: `comapre=` is not a key `#(column)` reads, so it does nothing (did you mean `compare=`?)',
            "remove it: #(column) reads only compare=",
         ],
      ]);
      const fix =
         'write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note';
      expect(shown('#(column) compare="nocase"')).toEqual([
         [
            "column-invalid",
            "malformed",
            '`#(column) compare="nocase"`: compare="nocase" is not read',
            fix,
         ],
      ]);
      expect(shown("#(column) compare")).toEqual([
         [
            "column-invalid",
            "malformed",
            "`#(column) compare`: compare= has no quoted value",
            fix,
         ],
      ]);
      // A parse failure is a failure, never read as no value.
      expect(shown('#(column) compare="exact')).toEqual([
         [
            "column-unparseable",
            "malformed",
            '`#(column) compare="exact`: does not parse (Unterminated string), so its compare= cannot be read',
            'fix its syntax, as #(column) compare="exact"',
         ],
      ]);
   });

   it("checks only the #(column) route on a query's or view's output", () => {
      const output = (text: string) =>
         annotationNearMisses([{ text, output: true }]).map((f) => f.code);
      expect(output('#(colum) compare="exact"')).toEqual([
         MATERIALIZATION_NEAR_MISS_CODE,
      ]);
      expect(output('#(column) type="x"')).toEqual(["column-unknown-key"]);
      for (const text of [
         "#(Doc) x",
         '#(materialise) name="t"',
         "#percent",
         "#column { width=lg }",
         "# column { width=lg }",
      ]) {
         expect(output(text)).toEqual([]);
      }
   });

   it("reports a prefix Malloy cannot route", () => {
      const [finding] = scan("#percent");
      expect(finding).toMatchObject({
         code: ANNOTATION_MALFORMED_ROUTE_CODE,
         outcome: "unservable",
      });
      expect(finding?.rewrite).toContain("`# …`");
   });

   it("reports nothing for the routes Publisher reads, glued prefixes included", () => {
      for (const text of [
         '#(classification) "phi.x"',
         "#(doc) Revenue",
         "#|(doc) Revenue\n|#",
         "#(markdown) **bold**",
         '#(carries) ["none"]',
         '#(carries)["none"]',
         '#"Orders',
         "#(secure)",
         '#(index) refresh="full"',
         "#(authorize) org_id = $ORG",
         '#@ persist name="t"',
         '#@ name="t" storage="lake"',
         '#(rollup) grain=["a"]',
         "##! experimental { persistence }",
      ]) {
         expect(scan(text)).toEqual([]);
      }
   });

   it("refuses a glued #(secure), which is read as secure", () => {
      for (const text of ["#(secure)x", "##(secure)x"]) {
         const findings = scan(text);
         expect(findings).toHaveLength(1);
         expect(findings[0]).toMatchObject({
            route: "secure",
            code: ANNOTATION_ACCESS_NEAR_MISS_CODE,
            outcome: "malformed",
            rewrite: "put a space after `#(secure)`",
         });
      }
   });

   it("reports a governance route spelled near, which is read as the route, and refuses it", () => {
      for (const [text, route] of [
         ['#( classification ) "phi.x"', "classification"],
         ['# (classification) "phi.x"', "classification"],
         ['#(Classification) "phi.x"', "classification"],
         ['#( carries ) ["none"]', "carries"],
         ["#(SECURE)", "secure"],
         ["#( secure )", "secure"],
      ] as const) {
         const findings = scan(text);
         expect({ text, findings: findings.length }).toEqual({
            text,
            findings: 1,
         });
         expect(findings[0]).toMatchObject({
            route,
            code: ANNOTATION_ACCESS_NEAR_MISS_CODE,
            outcome: "malformed",
            rewrite: `write \`#(${route})\``,
         });
         expect(findings[0]?.message).toContain("fails closed");
      }
   });

   it("reports nothing for render tags or another app's routes", () => {
      for (const text of [
         "# bar_chart",
         "# percent",
         "# size=lg",
         '# label="Total"',
         "#(my_app) anything",
         "#(https://example.com/v1) anything",
         "#(v1.2.3) anything",
         "#(dashboard) anything",
         "#(authorized_by) a person",
      ]) {
         expect(scan(text)).toEqual([]);
      }
   });

   it("carries the note's subject and location", () => {
      const at = {
         url: "file:///m.malloy",
         range: {
            start: { line: 3, character: 0 },
            end: { line: 3, character: 10 },
         },
      };
      const [finding] = annotationNearMisses([
         { text: "#(Doc) x", subject: "orders.total", at },
      ]);
      expect(finding).toMatchObject({ subject: "orders.total", at });
   });
});

describe("authoredNotes", () => {
   const duckdb = new DuckDBConnection("duckdb");
   afterAll(async () => {
      await duckdb.close();
   });

   async function compile(files: Record<string, string>, entry: string) {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map(
               Object.entries(files).map(([name, text]) => [
                  `file:///${name}`,
                  text,
               ]),
            ),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      });
      return (await runtime.loadModel(new URL(`file:///${entry}`)).getModel())
         ._modelDef;
   }

   it("reads every note the file wrote, once each, and none it imported", async () => {
      const modelDef = await compile(
         {
            "base.malloy": `#(Doc) the base
source: base is duckdb.sql("SELECT 1 AS a")
`,
            "m.malloy": `##(docs) the model
import "base.malloy"

#(clasification) "phi.x"
source: orders is base extend {
  #(Doc) a dimension
  dimension: b is a + 1
  #(Doc) a view
  view: by_b is { group_by: b }
}

source: copy is orders

#(Doc) a query
query: q is orders -> by_b
`,
         },
         "m.malloy",
      );
      const notes = authoredNotes(modelDef);
      expect(notes.map((n) => [n.subject, n.text.trim()])).toEqual([
         [undefined, "##(docs) the model"],
         ["q", "#(Doc) a query"],
         ["orders", '#(clasification) "phi.x"'],
         ["orders.b", "#(Doc) a dimension"],
         ["orders.by_b", "#(Doc) a view"],
      ]);
      const findings = annotationNearMisses(notes);
      expect(findings.map((f) => f.code)).toEqual(
         notes.map((n) =>
            n.subject === "orders"
               ? ANNOTATION_ACCESS_NEAR_MISS_CODE
               : ANNOTATION_NEAR_MISS_CODE,
         ),
      );
      // The editor's findings carry each one's location.
      const messages = nearMissLogMessages(modelDef);
      expect(messages.map((m) => [m.severity, m.at !== undefined])).toEqual(
         notes.map((n) => [n.subject === "orders" ? "error" : "warn", true]),
      );
   });

   // An imported file's notes are that file's to report, but a note this file
   // writes can sit on an imported source's fields: through `extend`,
   // `include`, and a join of either.
   const IMPORTED = `#(doc) the base
source: base is duckdb.sql("SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d, 5 AS e") extend {
  primary_key: a
  #(doc) a count
  measure: n is count()
  #(doc) a view
  view: v is { group_by: a; aggregate: n }
}
source: other is duckdb.sql("SELECT 1 AS a") extend {
  join_one: base with a
}
`;

   it("reads a note this file wrote on an imported source's fields, through extend, include and joins", async () => {
      const modelDef = await compile(
         {
            "base.malloy": IMPORTED,
            "m.malloy": `##! experimental.access_modifiers
import "base.malloy"
source: inc is base include {
  #(secrue)
  public: a
  public: b, n
}
source: joiner is other extend {
  join_one: inc on a = inc.a
  join_one: ext is base extend {
    #(scure)
    dimension: f is a
    view: w is {
      group_by:
        #(colum) compare="exact"
        b
    }
  } on a = ext.a
  join_one: hidden is base include {
    public: a
    #(secrue)
    public: c
  } on a = hidden.a
}
`,
         },
         "m.malloy",
      );
      const notes = authoredNotes(modelDef);
      expect(
         notes.map((n) => [n.subject, n.text.trim(), n.nested ?? false]),
      ).toEqual([
         [undefined, "##! experimental.access_modifiers", false],
         ["inc.a", "#(secrue)", false],
         ["joiner.ext.f", "#(scure)", true],
         ["joiner.hidden.c", "#(secrue)", true],
         ["joiner.ext.w.b", '#(colum) compare="exact"', false],
      ]);
      expect(
         annotationNearMisses(notes).map((f) => [f.code, f.subject]),
      ).toEqual([
         [ANNOTATION_ACCESS_NEAR_MISS_CODE, "inc.a"],
         [ANNOTATION_ACCESS_NEAR_MISS_CODE, "joiner.ext.f"],
         [ANNOTATION_ACCESS_NEAR_MISS_CODE, "joiner.hidden.c"],
         [MATERIALIZATION_NEAR_MISS_CODE, "joiner.ext.w.b"],
      ]);
   });

   it("does not read a field list that carries none of this file's notes", async () => {
      const modelDef = await compile(
         {
            "base.malloy": IMPORTED,
            "m.malloy": `import "base.malloy"
source: s is duckdb.sql("SELECT 1 AS a") extend {
  join_one: base with a
  #(scure)
  dimension: z is a
}
`,
         },
         "m.malloy",
      );
      // s's three fields fit the budget; the imported base and other, and
      // the join to base, are not read, so they take none of it.
      const notes = authoredNotes(modelDef, 3);
      expect(notes.some((n) => n.unread)).toBe(false);
      expect(notes.map((n) => [n.subject, n.text.trim()])).toEqual([
         ["s.z", "#(scure)"],
      ]);
   });

   it("tells the editor a misspelled materialization directive is an error, the load's outcome", async () => {
      const modelDef = await compile(
         {
            "m.malloy": `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")
#@persist name="t"
source: daily is base -> { group_by: a }
`,
         },
         "m.malloy",
      );
      expect(
         nearMissLogMessages(modelDef).map((m) => [m.code, m.severity]),
      ).toEqual([[MATERIALIZATION_NEAR_MISS_CODE, "error"]]);
   });

   it("reads #(column) notes on every field, query and view outputs included, and fails the load on each that cannot be read", async () => {
      const modelDef = await compile(
         {
            "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a, 2 AS b") extend {
  #(column) compare="exact"
  dimension: c is a + 1
  #(column) type="int"
  measure: n is count()
  view: v is {
    group_by:
      #(column) compare="nocase"
      a
    nest: deeper is {
      aggregate:
        #(colum) compare="exact"
        m is count()
    }
  }
}
#(extract) into="credible.q"
query: q is t -> {
  select:
    #(column) compare="exact
    b
    # column { width=lg }
    d is a * 2
}
source: s is t -> {
  select:
    #(Column) compare="exact"
    a
}
`,
         },
         "m.malloy",
      );
      const findings = annotationNearMisses(authoredNotes(modelDef)).filter(
         (f) => f.outcome === "malformed",
      );
      // q is an extract query: this check is the one owner of its #(column)
      // findings (the extract scan reports none), so each is reported once.
      expect(
         findings.map((f) => [
            f.code,
            f.subject,
            (f.at?.range.start.line ?? -1) + 1,
         ]),
      ).toEqual([
         // Declared fields first, then the outputs of queries and views.
         ["column-unknown-key", "t.n", 4],
         [MATERIALIZATION_NEAR_MISS_CODE, "s.a", 27],
         ["column-unparseable", "q.b", 20],
         ["column-invalid", "t.v.a", 8],
         [MATERIALIZATION_NEAR_MISS_CODE, "t.v.deeper.m", 12],
      ]);
      // The editor sees each as the error the load makes it.
      expect(
         nearMissLogMessages(modelDef)
            .filter((m) => m.severity === "error")
            .map((m) => m.code),
      ).toEqual(findings.map((f) => f.code));
   });
});
