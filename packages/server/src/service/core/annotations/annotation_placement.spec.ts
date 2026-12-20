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
   ANNOTATION_UNPARSEABLE_CODE,
   ANNOTATION_WALK_INCOMPLETE_CODE,
   annotationNearMisses,
   authoredNotes,
} from "../../model/annotation_near_miss";
import {
   misplacedRouteFindings,
   unparseableRouteFindings,
} from "./annotation_placement";
import { nearMissCode, PUBLISHER_ROUTES } from "./annotation_reader";
import { nearMissLogMessages } from "../../compile/compile_source";
import { testFileURL } from "../../../test_helpers/test_file_url";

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
  dimension: m is a
  #(index) refresh="full"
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
         // A retired route's own finding comes from the scan of each note,
         // before the placement check's.
         ["text-retired", "s2"],
         ["secure-misplaced", undefined],
         ["index-misplaced", "ORG"],
         ["authorize-misplaced", "OTHER"],
         ["rollup-misplaced", "q"],
         ["secure-misplaced", "s"],
         ["materialize-misplaced", "s.m"],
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
         "`##(secure)` is misplaced: it is on the model file (`##`), where nothing reads it, and it attaches to a given",
         "`#(secure)` is misplaced: it is on a source, where nothing reads it, and it attaches to a given",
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
  #(index) refresh="full"
  #(dbmeta) description="a column"
  dimension: d is a
  #@ persist
  view: v is { group_by: a }
  #(materialize) name="v2"
  view: v2 is { group_by: a }
}
#@ persist
query: q is raw -> { group_by: a }
#(materialize) name="q2"
query: q2 is raw -> { group_by: a }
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

   it("judges a note where it was written, whether or not a join copies it", async () => {
      // A copy on a join never rescues a misplaced original.
      expect(
         await failures(`#(classification) "phi.x"
source: base is raw
`),
      ).toEqual([["classification-misplaced", "base"]]);
      expect(
         await failures(`#(classification) "phi.x"
source: base is raw
source: other is raw extend {
  join_one: base on a = base.a
}
`),
      ).toEqual([["classification-misplaced", "base"]]);
   });

   it("places `#@ persist` by its directive, and `#(rollup)` on a measure", async () => {
      expect(
         await failures(`source: s is raw extend {
  #@ persist name="m"
  measure: total is b.sum()
  #(rollup) grain=["a"]
  measure: total2 is b.sum()
}
#(rollup) grain=["a"]
query: q is raw -> { group_by: a }
`),
      ).toEqual([
         ["rollup-misplaced", "q"],
         ["persist-misplaced", "s.total"],
      ]);
      const [finding] = misplacedRouteFindings([
         { text: '#@ persist name="m"', placement: "measure" },
      ]);
      expect(finding?.message).toBe(
         "`#@ persist` is misplaced: it is on a measure, where nothing reads it, and it attaches to a source, a named query or a view",
      );
   });

   it("reads the fields a join's extend {} and an inline query source declare", async () => {
      expect(
         await failures(`source: s is raw extend {
  join_one: j is raw extend {
    #(access_filter) $ORG = 'x'
    dimension: jd is a + 1
    #(authorize) $ORG = 'x'
    dimension: je is a + 2
  } on a = j.a
}
given: ORG :: string
query: q is raw extend {
  #(secure)
  dimension: qd is a + 2
} -> { group_by: qd }
source: qs is raw extend {
  #(materialize)
  dimension: sd is a + 3
} -> { group_by: sd }
`),
      ).toEqual([
         ["access-filter-misplaced", "s.j.jd"],
         ["authorize-misplaced", "s.j.je"],
         ["secure-misplaced", "q.qd"],
         ["materialize-misplaced", "qs.sd"],
      ]);
      // A misspelling there is a near miss too.
      const modelDef = await compile({
         "m.malloy": `${HEAD}source: s is raw extend {
  join_one: j is raw extend {
    #(clasification) "x"
    dimension: jd is a + 1
  } on a = j.a
}
`,
      });
      expect(
         annotationNearMisses(authoredNotes(modelDef)).map((f) => [
            f.code,
            f.subject,
         ]),
      ).toEqual([[nearMissCode("classification"), "s.j.jd"]]);
   });

   it("reads joins at any depth, each struct once", async () => {
      expect(
         await failures(`given: ORG :: string
source: s is raw extend {
  join_one: j1 is raw extend {
    join_one: j2 is raw extend {
      join_one: j3 is raw extend {
        join_one: j4 is raw extend {
          #(authorize) $ORG = 'x'
          dimension: deep is a + 1
          #(secure)
          dimension: deeper is a + 2
        } on a = j4.a
      } on a = j3.a
    } on a = j2.a
  } on a = j1.a
}
`),
      ).toEqual([
         ["authorize-misplaced", "s.j1.j2.j3.j4.deep"],
         ["secure-misplaced", "s.j1.j2.j3.j4.deeper"],
      ]);
   });

   it("reads a field set that differs from another only in its notes", async () => {
      // An include re-annotates a field that keeps its column's location.
      const modelDef = await compile({
         "m.malloy": `##! experimental { persistence givens access_modifiers }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
source: t is raw include {
  public:
    #(secure)
    a
}
source: u is raw include {
  public:
    #(column) compare="nocase"
    b
}
source: s is raw extend {
  join_one: j is raw include {
    public:
      #(secure)
      a
  } on a = j.a
  join_one: q1 is raw -> {
    #(secure)
    group_by: a
  } on a = q1.a
  join_one: q2 is raw -> {
    #(doc) the same query, with another note
    group_by: a
  } on a = q2.a
}
`,
      });
      expect(
         annotationNearMisses(authoredNotes(modelDef))
            .filter((f) => f.outcome === "malformed")
            .map((f) => [f.code, f.subject]),
      ).toEqual([
         ["column-bad-value", "u.b"],
         ["secure-misplaced", "t.a"],
         ["secure-misplaced", "s.j.a"],
         ["secure-misplaced", "s.q1.a"],
      ]);
   });

   it("reads the outputs of a view declared inside a join", async () => {
      expect(
         await failures(`source: s is raw extend {
  join_one: j is raw extend {
    view: v is {
      #(column) compare="nocase"
      group_by: a
    }
  } on a = j.a
}
`),
      ).toEqual([["column-bad-value", "s.j.v.a"]]);
   });

   it("fails the load when the walk runs out of budget, and still reads every output", async () => {
      const modelDef = await compile({
         "m.malloy": `${HEAD}source: s is raw extend {
  join_one: j is raw extend {
    #(secure)
    dimension: d is a
  } on a = j.a
}
query: q is raw -> {
  #(column) compare="nocase"
  group_by: a
}
`,
      });
      // s's own fields fit; j's extension does not. raw carries none of this
      // file's notes, so it is not read and takes none of the budget.
      const notes = authoredNotes(modelDef, 5);
      expect(
         annotationNearMisses(notes)
            .filter((f) => f.outcome === "malformed")
            .map((f) => [f.code, f.subject]),
      ).toEqual([
         [ANNOTATION_WALK_INCOMPLETE_CODE, "s.j"],
         ["column-bad-value", "q.a"],
      ]);
      // With room to read it, there is no walk finding, and the note is read.
      expect(
         annotationNearMisses(authoredNotes(modelDef))
            .filter((f) => f.outcome === "malformed")
            .map((f) => f.code),
      ).toEqual(["column-bad-value", "secure-misplaced"]);
   });

   it("fails the load when the budget runs out exactly at the end of a level with a list still to read", async () => {
      const modelDef = await compile({
         "m.malloy": `${HEAD}source: s is raw extend {
  join_one: j is raw extend {
    #(secure)
    dimension: d is a
  } on a = j.a
}
`,
      });
      // s's three fields use the whole budget; j, still to read, is unread.
      expect(
         annotationNearMisses(authoredNotes(modelDef, 3))
            .filter((f) => f.outcome === "malformed")
            .map((f) => [f.code, f.subject]),
      ).toEqual([[ANNOTATION_WALK_INCOMPLETE_CODE, "s.j"]]);
   });

   it("places #(column) on a field, and fails it on a source or the model as column-misplaced", async () => {
      expect(
         await failures(`##(column) compare="exact"
#(column) compare="exact"
source: s is raw extend {
  #(column) compare="exact"
  dimension: d is a
}
`),
      ).toEqual([
         ["column-misplaced", undefined],
         ["column-misplaced", "s"],
      ]);
      const [finding] = misplacedRouteFindings([
         { text: '#(column) compare="exact"', placement: "source" },
      ]);
      expect(finding?.message).toBe(
         "`#(column)` is misplaced: it is on a source, where nothing reads it, and it attaches to a dimension, a measure, a view or a join",
      );
   });

   it("checks no output field of a query or view for placement or parse", async () => {
      // `#(doc)` and the like on an output are the renderer's and the docs';
      // only `#(column)` is read there.
      expect(
         await failures(`query: q is raw -> {
  #(doc) the count
  #(secure)
  #(dbmeta) description="unclosed
  group_by: a
}
`),
      ).toEqual([]);
   });

   it("leaves a placement a route's own reader refuses to that reader", async () => {
      // The rollup planner refuses a rollup on a dimension (rollup-misplaced),
      // and the gate check a gate on a field; neither gets a second finding here.
      const notes = [
         { text: "#(rollup) grain=[a]", placement: "dimension" },
         { text: "#(authorize) $ORG = 'x'", placement: "measure" },
         { text: '#(extract) into="t"', placement: "dimension" },
      ] as const;
      expect(misplacedRouteFindings(notes)).toEqual([]);
      // `#(index)` has no reader of its own for placement: off a dimension,
      // public or not, it is index-misplaced here.
      expect(
         misplacedRouteFindings(
            (["measure", "view", "join"] as const).map((placement) => ({
               text: "#(index)",
               placement,
            })),
         ).map((f) => f.code),
      ).toEqual(["index-misplaced", "index-misplaced", "index-misplaced"]);
      // A `#@ persist` on a dimension is no rollup: nothing else reads it.
      expect(
         misplacedRouteFindings([
            { text: '#@ persist name="t"', placement: "dimension" },
         ]).map((f) => f.code),
      ).toEqual(["persist-misplaced"]);
   });

   it("is an error in the editor, as the load's outcome", async () => {
      const modelDef = await compile({
         "m.malloy": `${HEAD}#(secure)
source: s is raw
`,
      });
      expect(
         nearMissLogMessages(modelDef).map((m) => [m.code, m.severity]),
      ).toEqual([["secure-misplaced", "error"]]);
   });
});

describe("a tag that does not parse on an owned route", () => {
   const scan = (text: string) =>
      unparseableRouteFindings([{ text }]).map((f) => f.code);

   it("fails the load under the route's -unparseable code", () => {
      expect(scan('#(dbmeta) description="raw rows')).toEqual([
         "dbmeta-unparseable",
      ]);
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
      expect(scan("#(index) values=[a, b")).toEqual([]);
      expect(scan('#(materialize) name="t')).toEqual([]);
      expect(scan('#@ persist name="t')).toEqual([]);
      expect(scan('#(extract) into="t')).toEqual([]);
      expect(scan('#(column) compare="exact')).toEqual([]);
      expect(scan('#(dbmeta) description=@env.X "')).toEqual([]);
      expect(scan('# label="x')).toEqual([]);
   });
});

describe("the reserved routes", () => {
   const scan = (text: string) => annotationNearMisses([{ text }]);

   it("are owned, read by nothing, and checked for nothing", async () => {
      for (const route of ["test", "pipeline", "contract"]) {
         expect(PUBLISHER_ROUTES[route]?.reserved).toBe(true);
         expect(
            scan(`#(${route}) anything at all ="`).map((f) => f.code),
         ).toEqual([]);
         expect(
            misplacedRouteFindings([
               { text: `#(${route}) x`, placement: "model" },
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
         ["#(pipline) x", "#(pipeline)"],
         ["#(pipelines) x", "#(pipeline)"],
         // A near miss of a route retired for #(pipeline) points there.
         ["#(dbtt) x", "#(pipeline)"],
         ["#(ingests) x", "#(pipeline)"],
         ["#(contracts) x", "#(contract)"],
      ]) {
         const [finding] = scan(text);
         expect(finding).toMatchObject({
            code: nearMissCode(meant.slice(2, -1)),
            outcome: "unservable",
         });
         expect(finding?.message).toContain(`did you mean \`${meant}\`?`);
      }
   });

   it("glued, stay the malformed prefix they were, a warning", () => {
      for (const route of ["test", "pipeline", "contract"]) {
         expect(scan(`#(${route})x`).map((f) => [f.code, f.outcome])).toEqual([
            [ANNOTATION_UNPARSEABLE_CODE, "unservable"],
         ]);
      }
   });

   it("never take #(text) for a near miss of #(test), nor suggest it", () => {
      // `#(text)` is retired: its own finding, never a near miss.
      for (const text of ["##(text) old prose", "#(text) old prose"]) {
         expect(scan(text).map((f) => f.code)).toEqual(["text-retired"]);
      }
      // One edit from both `text` and `test`: only the route is suggested.
      const [finding] = scan("#(tet) x");
      expect(finding?.message).toContain("did you mean `#(test)`?");
      expect(PUBLISHER_ROUTES.text?.aliasOf).toBe("markdown");
   });
});
