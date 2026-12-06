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
   ANNOTATION_NEAR_MISS_CODE,
   annotationNearMisses,
   authoredNotes,
} from "./annotation_near_miss";
import {
   misplacedRouteFindings,
   unparseableRouteFindings,
} from "./annotation_placement";
import { PUBLISHER_ROUTES } from "./annotation_reader";
import { nearMissLogMessages } from "./compile_source";
import { testFileURL } from "../test_helpers/test_file_url";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function compile(files: Record<string, string>, entry = "m.malloy") {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map(
            Object.entries(files).map(([name, text]) => [
               testFileURL(name),
               text,
            ]),
         ),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   return (await runtime.loadModel(new URL(testFileURL(entry))).getModel())
      ._modelDef;
}

const HEAD = `##! experimental { persistence givens }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
`;

/** The load-failing findings on one compiled file, as `[code, subject]`. */
async function failures(text: string, files: Record<string, string> = {}) {
   const modelDef = await compile({ ...files, "m.malloy": `${HEAD}${text}` });
   return annotationNearMisses(authoredNotes(modelDef))
      .filter((f) => f.outcome === "malformed")
      .map((f) => [f.code, f.subject]);
}

describe("a note where its route does not attach", () => {
   it("fails the load under the route's -invalid code, naming where", async () => {
      expect(
         await failures(`##(secure)
#(secure)
source: s is raw extend {
  #(materialize) name="t"
  view: v is { group_by: a }
  #(index) n=1
  dimension: d is a
}
#(index)
given: ORG :: string
#(rollup) grain=[a]
query: q is raw -> { group_by: a }
#(text) old prose
source: s2 is raw
#(authorize) $ORG = 'x'
given: OTHER :: string
`),
      ).toEqual([
         ["secure-invalid", undefined],
         ["index-invalid", "ORG"],
         ["authorize-invalid", "OTHER"],
         ["rollup-invalid", "q"],
         ["secure-invalid", "s"],
         ["markdown-invalid", "s2"],
         ["materialize-invalid", "s.v"],
      ]);
   });

   it("says where the route attaches, and spells a model note with ##", async () => {
      const modelDef = await compile({
         "m.malloy": `${HEAD}##(secure)
#(secure)
source: s is raw
`,
      });
      const findings = misplacedRouteFindings(authoredNotes(modelDef));
      expect(findings.map((f) => f.message)).toEqual([
         "`##(secure)` on the model file (`##`) is read by nothing, so it does nothing: `#(secure)` attaches to a given",
         "`#(secure)` on a source is read by nothing, so it does nothing: `#(secure)` attaches to a given",
      ]);
      expect(findings[0]?.rewrite).toBe("move it onto a given, or remove it");
      expect(findings.every((f) => f.at)).toBe(true);
   });

   it("leaves every note where its route attaches alone", async () => {
      expect(
         await failures(`#(secure)
#(doc) the org
given: ORG :: string
#(materialize) name="t"
#(carries) ["none"]
#(dbmeta) description="raw rows"
source: s is raw extend {
  #(rollup) grain=[a]
  #(classification) "none"
  measure: total is b.sum()
  #(index) n=1
  #(dbmeta) description="a column"
  dimension: d is a
  #@ persist name="v"
  view: v is { group_by: a }
}
#@ persist name="q"
query: q is raw -> { group_by: a }
##(text) old prose
##(markdown) prose
#(markdown) prose
source: s2 is raw
`),
      ).toEqual([]);
   });

   it("counts a note where it was written, not on a join Malloy copied it to", async () => {
      // An unannotated join carries its source's notes by reference.
      expect(
         await failures(`#(materialize) name="t"
source: base is raw
source: other is raw extend {
  join_one: base on a = base.a
}
`),
      ).toEqual([]);
   });

   it("leaves a placement a route's own reader refuses to that reader", async () => {
      // The rollup planner refuses a rollup on a dimension (rollup-not-a-measure),
      // and the gate check a gate on a field; neither gets a second finding here.
      const notes = [
         { text: '#@ preaggregate grain=["a"]', placements: ["dimension"] },
         { text: "#(rollup) grain=[a]", placements: ["dimension"] },
         { text: "#(authorize) $ORG = 'x'", placements: ["measure"] },
         { text: '#(extract) into="t"', placements: ["dimension"] },
         { text: "#(index) n=1", placements: ["measure"] },
      ] as const;
      expect(misplacedRouteFindings(notes)).toEqual([]);
      // A `#@ persist` on a dimension is no rollup: nothing else reads it.
      expect(
         misplacedRouteFindings([
            { text: '#@ persist name="t"', placements: ["dimension"] },
         ]).map((f) => f.code),
      ).toEqual(["persist-invalid"]);
   });

   it("is an error in the editor, as the load's outcome", async () => {
      const modelDef = await compile({
         "m.malloy": `${HEAD}#(secure)
source: s is raw
`,
      });
      expect(
         nearMissLogMessages(modelDef).map((m) => [m.code, m.severity]),
      ).toEqual([["secure-invalid", "error"]]);
   });
});

describe("a tag that does not parse on an owned route", () => {
   const scan = (text: string) =>
      unparseableRouteFindings([{ text }]).map((f) => f.code);

   it("fails the load under the route's -unparseable code", () => {
      expect(scan('#(dbmeta) description="raw rows')).toEqual([
         "dbmeta-unparseable",
      ]);
      expect(scan("#(index) values=[a, b")).toEqual(["index-unparseable"]);
      expect(
         unparseableRouteFindings([{ text: '#(dbmeta) description="x' }])[0]
            ?.message,
      ).toBe(
         "`#(dbmeta)` does not parse (Unterminated string), so what it declares cannot be read",
      );
   });

   it("leaves a tag that parses, a route with its own parse check, and an @env. note alone", () => {
      expect(scan('#(dbmeta) description="raw rows"')).toEqual([]);
      expect(scan("#(index) n=-1")).toEqual([]);
      expect(scan("#(index) primary_key")).toEqual([]);
      expect(scan('#(materialize) name="t')).toEqual([]);
      expect(scan('#@ persist name="t')).toEqual([]);
      expect(scan('#(extract) into="t')).toEqual([]);
      expect(scan('#(dbmeta) description=@env.X "')).toEqual([]);
      expect(scan('# label="x')).toEqual([]);
   });
});

describe("the reserved routes", () => {
   const scan = (text: string) => annotationNearMisses([{ text }]);

   it("are owned, read by nothing, and checked for nothing", async () => {
      for (const route of ["test", "dbt", "ingest", "contract"]) {
         expect(PUBLISHER_ROUTES[route]?.reserved).toBe(true);
         expect(
            scan(`#(${route}) anything at all ="`).map((f) => f.code),
         ).toEqual([]);
         expect(
            misplacedRouteFindings([
               { text: `#(${route}) x`, placements: ["model"] },
            ]),
         ).toEqual([]);
      }
      // A package that already used one as its own tag still loads.
      expect(
         await failures(`#(test) mine
source: s is raw extend {
  #(contract) mine too
  dimension: d is a
}
`),
      ).toEqual([]);
   });

   it("are what a near miss of one is pointed at, as a warning", () => {
      for (const [text, meant] of [
         ["#(tests) x", "#(test)"],
         ["#(dbtt) x", "#(dbt)"],
         ["#(ingests) x", "#(ingest)"],
         ["#(contracts) x", "#(contract)"],
      ]) {
         const [finding] = scan(text);
         expect(finding).toMatchObject({
            code: ANNOTATION_NEAR_MISS_CODE,
            outcome: "unservable",
         });
         expect(finding?.message).toContain(`did you mean \`${meant}\`?`);
      }
   });

   it("never take #(text) for a near miss of #(test), nor suggest it", () => {
      expect(scan("##(text) old prose")).toEqual([]);
      expect(scan("#(text) old prose")).toEqual([]);
      // One edit from both `text` and `test`: only the route is suggested.
      const [finding] = scan("#(tet) x");
      expect(finding?.message).toContain("did you mean `#(test)`?");
      expect(PUBLISHER_ROUTES.text?.aliasOf).toBe("markdown");
   });
});
