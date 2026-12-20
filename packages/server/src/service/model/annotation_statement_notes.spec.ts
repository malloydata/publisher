// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { annotationNearMisses, authoredNotes } from "./annotation_near_miss";
import {
   checksStatementNotes,
   multiDeclarationCode,
} from "../core/annotations/annotation_placement";
import {
   attachesToOf,
   PUBLISHER_ROUTES,
   type Placement,
} from "../core/annotations/annotation_reader";
import { nearMissLogMessages } from "../compile/compile_source";
import { nearMissGateLines } from "../materialization/plan/load_gate_text";
import { testFileURL } from "../../test_helpers/test_file_url";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function compile(text: string) {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[testFileURL("m.malloy"), `${HEAD}${text}`]]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   return (await runtime.loadModel(new URL(testFileURL("m.malloy"))).getModel())
      ._modelDef;
}

const HEAD = `##! experimental { persistence givens access_modifiers }
source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")
`;

/** The statement findings on one file, as `[code, message]`. */
async function statementFindings(text: string) {
   const findings = annotationNearMisses(authoredNotes(await compile(text)));
   return findings
      .filter((f) => / fields it (declares|names) /.test(f.message))
      .map((f) => [f.code, f.message]);
}

/** A note on `route` as it is written. */
function noteOn(route: string): string {
   return route === "@" ? "#@ persist" : `#(${route})`;
}

// `#(preaggregate)` is retired: a note on it has its one finding, with the
// `#(rollup)` rewrite (retired_preaggregate.ts), wherever it is written.
const ROUTES = Object.keys(PUBLISHER_ROUTES)
   .filter(checksStatementNotes)
   .filter((route) => route !== "preaggregate");

/**
 * Each statement, declaring one field and two, with where the note sits:
 * on a source's field (a placement) or a query's output (none).
 */
const STATEMENTS: {
   keyword: string;
   placement?: Placement;
   one: (note: string) => string;
   two: (note: string) => string;
   names: string;
}[] = [
   {
      keyword: "dimension:",
      placement: "dimension",
      one: (n) => `source: s is raw extend {\n  ${n}\n  dimension: x is a\n}`,
      two: (n) =>
         `source: s is raw extend {\n  ${n}\n  dimension: x is a, y is b\n}`,
      names: "x, y",
   },
   {
      keyword: "measure:",
      placement: "measure",
      one: (n) =>
         `source: s is raw extend {\n  ${n}\n  measure: x is count()\n}`,
      two: (n) =>
         `source: s is raw extend {\n  ${n}\n  measure: x is count(), y is sum(a)\n}`,
      names: "x, y",
   },
   {
      keyword: "join_one:",
      placement: "join",
      one: (n) =>
         `source: s is raw extend {\n  ${n}\n  join_one: j1 is raw on j1.a = a\n}`,
      two: (n) =>
         `source: s is raw extend {\n  ${n}\n  join_one: j1 is raw on j1.a = a, j2 is raw on j2.a = a\n}`,
      names: "j1, j2",
   },
   {
      keyword: "view:",
      placement: "view",
      one: (n) =>
         `source: s is raw extend {\n  ${n}\n  view: v1 is { group_by: a }\n}`,
      two: (n) =>
         `source: s is raw extend {\n  ${n}\n  view: v1 is { group_by: a }, v2 is { group_by: b }\n}`,
      names: "v1, v2",
   },
   {
      keyword: "group_by:",
      one: (n) =>
         `source: s is raw extend {\n  view: v is {\n    ${n}\n    group_by: a\n  }\n}`,
      two: (n) =>
         `source: s is raw extend {\n  view: v is {\n    ${n}\n    group_by: a, b\n  }\n}`,
      names: "a, b",
   },
   {
      keyword: "select:",
      one: (n) =>
         `source: s is raw extend {\n  view: v is {\n    ${n}\n    select: a\n  }\n}`,
      two: (n) =>
         `source: s is raw extend {\n  view: v is {\n    ${n}\n    select: a, b\n  }\n}`,
      names: "a, b",
   },
   {
      keyword: "aggregate:",
      one: (n) => `query: q is raw -> {\n  ${n}\n  aggregate: n is count()\n}`,
      two: (n) =>
         `query: q is raw -> {\n  ${n}\n  aggregate: n is count(), t is sum(a)\n}`,
      names: "n, t",
   },
];

describe("a route note before a field statement", () => {
   for (const { keyword, placement, one, two, names } of STATEMENTS) {
      describe(keyword, () => {
         it("loads before a statement that declares one field, on every route", async () => {
            for (const route of ROUTES) {
               expect([
                  route,
                  await statementFindings(one(noteOn(route))),
               ]).toEqual([route, []]);
            }
         });

         it("fails the load before a statement that declares two, on every route that attaches there", async () => {
            for (const route of ROUTES) {
               const note = noteOn(route);
               const attaches =
                  placement === undefined ||
                  attachesToOf(route, note).placements.includes(placement);
               expect([route, await statementFindings(two(note))]).toEqual([
                  route,
                  attaches
                     ? [
                          [
                             multiDeclarationCode(route),
                             `\`${note}\` before \`${keyword}\` applies to all 2 fields it declares (${names})`,
                          ],
                       ]
                     : [],
               ]);
            }
         });
      });
   }

   it("fails on a source defined by a query, naming its statement", async () => {
      expect(
         await statementFindings(
            `source: q is raw -> {\n  #(column) compare="exact"\n  select: a, b\n}`,
         ),
      ).toEqual([
         [
            "column-multi-declaration",
            '`#(column) compare="exact"` before `select:` applies to all 2 fields it declares (a, b)',
         ],
      ]);
      expect(
         await statementFindings(
            `source: q is raw -> {\n  #(classification) "pii"\n  group_by: a, b\n}`,
         ),
      ).toEqual([
         [
            "classification-multi-declaration",
            '`#(classification) "pii"` before `group_by:` applies to all 2 fields it declares (a, b)',
         ],
      ]);
   });

   it("names a measure a view aggregates by reference as `aggregate:`", async () => {
      expect(
         await statementFindings(`source: s is raw extend {
  measure: n is count()
  measure: t is sum(a)
  view: v is {
    #(doc) totals
    aggregate: n, t
  }
}`),
      ).toEqual([
         [
            "doc-multi-declaration",
            "`#(doc) totals` before `aggregate:` applies to all 2 fields it declares (n, t)",
         ],
      ]);
   });

   it("leaves a note written on each field, and one before source:, view: or query:", async () => {
      expect(
         await statementFindings(`#(doc) a source
source: s is raw extend {
  dimension:
    #(index)
    x is a
    #(classification) "pii"
    y is b
  #(doc) one view
  view: v is { group_by: a }
}
#(doc) a query
query: q is raw -> { group_by: a }`),
      ).toEqual([]);
   });

   it("counts one field when a block note or a comment comes before the next statement", async () => {
      expect(
         await statementFindings(`source: users is raw extend { primary_key: a }
source: s is raw extend {
  #(doc) "x"
  join_one: users with a
  #|(doc) long
  text over two lines
  |#
  join_one: u2 is users with b
  #(doc) "one"
  dimension: c is a
  // a comment
  #(classification) "pii"
  # label="B"
  dimension: d is b
}`),
      ).toEqual([]);
   });

   it("fails before an include's `*`, which names every field", async () => {
      expect(
         await statementFindings(`source: t is raw include {
  #(classification) "none"
  public: *
}`),
      ).toEqual([
         [
            "classification-multi-declaration",
            '`#(classification) "none"` before `public:` applies to all 2 fields it names (a, b)',
         ],
      ]);
   });

   it("reads the extension an inline query runs on in a model with no join", async () => {
      expect(
         await statementFindings(`query: q is raw extend {
  #(doc) both
  dimension: x is a, y is b
} -> { group_by: x }
source: qs is raw extend {
  #(doc) pair
  measure: n is count(), t is sum(a)
} -> { aggregate: n }`),
      ).toEqual([
         [
            "doc-multi-declaration",
            "`#(doc) both` before `dimension:` applies to all 2 fields it declares (x, y)",
         ],
         [
            "doc-multi-declaration",
            "`#(doc) pair` before `measure:` applies to all 2 fields it declares (n, t)",
         ],
      ]);
      const misplaced = annotationNearMisses(
         authoredNotes(
            await compile(`query: q is raw extend {
  #(secure)
  dimension: x is a
} -> { group_by: x }`),
         ),
      );
      expect(misplaced.map((f) => f.code)).toEqual(["secure-misplaced"]);
   });

   it("reads nothing before `select: *`, which Malloy drops", async () => {
      const modelDef = await compile(`source: s is raw extend {
  view: v is {
    #(doc) every
    select: *
  }
}`);
      expect(
         authoredNotes(modelDef).filter((n) => n.text.includes("every")),
      ).toEqual([]);
   });

   it("fails before a rename: list", async () => {
      expect(
         await statementFindings(`source: s is raw extend {
  #(doc) both
  rename: aa is a, bb is b
}`),
      ).toEqual([
         [
            "doc-multi-declaration",
            "`#(doc) both` before `rename:` applies to all 2 fields it declares (aa, bb)",
         ],
      ]);
   });

   it("fails before an include's access list that names two fields, and loads before one that names one", async () => {
      expect(
         await statementFindings(`source: t is raw include {
  #(classification) "none"
  public: a, b
}
source: u is raw include {
  #(classification) "none"
  public: a
  #(classification) "none"
  internal: b
}`),
      ).toEqual([
         [
            "classification-multi-declaration",
            '`#(classification) "none"` before `public:` applies to all 2 fields it names (a, b)',
         ],
      ]);
   });

   it("fails before an include's access list in a join's source", async () => {
      expect(
         await statementFindings(`source: s is raw extend {
  join_one: j is raw include {
    #(doc) both
    internal: a, b
  } on 1 = 1
}`),
      ).toEqual([
         [
            "doc-multi-declaration",
            "`#(doc) both` before `internal:` applies to all 2 fields it names (a, b)",
         ],
      ]);
   });

   it("fails the load with a line-first message", async () => {
      const findings = annotationNearMisses(
         authoredNotes(
            await compile(`source: s is raw extend {
  #(classification) "pii"
  dimension: x is a, y is b
}`),
         ),
      );
      expect(nearMissGateLines("m.malloy", findings)).toEqual([
         'm.malloy line 4: `#(classification) "pii"` before `dimension:` applies to all 2 fields it declares (x, y); write it before each field. [classification-multi-declaration]',
      ]);
   });

   it("is an error on compile_model, with the rewrite", async () => {
      const messages = nearMissLogMessages(
         await compile(`source: s is raw extend {
  #(classification) "pii"
  dimension: x is a, y is b
}`),
      );
      expect(
         messages.map((m) => [
            m.code,
            m.severity,
            m.message,
            m.at?.range.start.line,
         ]),
      ).toEqual([
         [
            "classification-multi-declaration",
            "error",
            '`#(classification) "pii"` before `dimension:` applies to all 2 fields it declares (x, y); write it before each field',
            3,
         ],
      ]);
   });

   it("is reported once, where the note was written, when a source extends it", async () => {
      expect(
         await statementFindings(`source: s is raw extend {
  #(doc) both
  dimension: x is a, y is b
}
source: t is s extend { dimension: z is a }`),
      ).toEqual([
         [
            "doc-multi-declaration",
            "`#(doc) both` before `dimension:` applies to all 2 fields it declares (x, y)",
         ],
      ]);
   });
});
