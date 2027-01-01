// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The registry's enforcement modes (`PUBLISHER_ROUTES`): a route deprecated
 * as a whole (`replacedBy`) gets one finding per note, and a route whose
 * `enforcement` is `"warn"` reports what it would fail the load on as a
 * warning, so a package that loads today still loads.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { annotationNearMisses, authoredNotes } from "./annotation_near_miss";
import {
   deprecatedRouteCode,
   deprecatedRouteCodes,
   enforced,
} from "../core/annotations/annotation_placement";
import {
   findingSeverity,
   PUBLISHER_ROUTES,
} from "../core/annotations/annotation_reader";
import { testFileURL } from "../../test_helpers/test_file_url";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function findings(text: string) {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[testFileURL("m.malloy"), text]]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const modelDef = (
      await runtime.loadModel(new URL(testFileURL("m.malloy"))).getModel()
   )._modelDef;
   return annotationNearMisses(authoredNotes(modelDef)).map((f) => ({
      code: f.code,
      severity: findingSeverity(f),
      subject: f.subject,
      message: f.message,
      rewrite: f.rewrite,
   }));
}

const RAW = `source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")`;

describe("enforcement", () => {
   it("makes a malformed finding on a warn route a warning, and leaves the others alone", () => {
      const out = enforced([
         {
            route: "agent-hidden",
            outcome: "malformed",
            code: "x",
            message: "m",
         },
         { route: "secure", outcome: "malformed", code: "y", message: "m" },
      ]);
      expect(out.map(findingSeverity)).toEqual(["warn", "error"]);
      expect(PUBLISHER_ROUTES["agent-hidden"]?.enforcement).toBe("warn");
   });
});

describe("#(agent-hidden), deprecated, warning until 1.0.0 (D1)", () => {
   it("warns on a source's mark, and fails nothing", async () => {
      const out = await findings(`#(agent-hidden)\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: "deprecated-agent-hidden",
            severity: "warn",
            subject: "raw",
         }),
      ]);
   });

   it("says it has no effect, and names curation, which also makes a source unqueryable by name", async () => {
      const [finding] = await findings(`#(agent-hidden)\n${RAW}\n`);
      expect(finding?.message).toContain("is deprecated and has no effect");
      expect(finding?.message).toContain(
         "1.0.0 refuses a new publish with it, and a version already published keeps loading",
      );
      expect(finding?.message).toContain("is ignored");
      expect(finding?.rewrite).toContain("remove it");
      expect(finding?.rewrite).toContain("index.malloy");
      expect(finding?.rewrite).toContain("not queryable by name");
   });

   it("warns on a model file's mark", async () => {
      expect(
         (await findings(`##(agent-hidden)\n${RAW}\n`)).map((f) => [
            f.code,
            f.severity,
         ]),
      ).toEqual([["deprecated-agent-hidden", "warn"]]);
   });

   it.each(["#[agent-hidden]", "# agent-hidden", "#( agent-hidden )"])(
      "warns once on %s, a spelling of the mark",
      async (mark) => {
         expect(
            (await findings(`${mark}\n${RAW}\n`)).map((f) => [
               f.code,
               f.severity,
            ]),
         ).toEqual([["deprecated-agent-hidden", "warn"]]);
      },
   );

   it("warns agent-hidden-invalid on a field, never failing the load", async () => {
      const out = await findings(
         `${RAW} extend {\n  #(agent-hidden)\n  dimension: c is a\n}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["agent-hidden-invalid", "warn"],
      ]);
   });
});

describe("##(filters), deprecated", () => {
   it("is spelled by its enforcement: deprecated- while it warns", () => {
      expect(PUBLISHER_ROUTES.filters?.enforcement).toBe("warn");
      expect(deprecatedRouteCode("filters")).toBe("deprecated-filters");
      expect(deprecatedRouteCodes()).toEqual([
         "dbt-retired",
         "deprecated-agent-hidden",
         "deprecated-filter",
         "deprecated-filters",
         "freshness-key-unknown",
         "ingest-retired",
         "preaggregate-retired",
         "text-retired",
      ]);
   });

   it("warns with the given: rewrite", async () => {
      const out = await findings(`##(filters) ["raw.a"]\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: "deprecated-filters",
            severity: "warn",
         }),
      ]);
      expect(out[0]?.rewrite).toContain("given:");
   });

   it("warns on a glued payload too", async () => {
      const out = await findings(`##(filters)["raw.a"]\n${RAW}\n`);
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["deprecated-filters", "warn"],
      ]);
   });

   it("is never suggested for a near miss", async () => {
      const out = await findings(`#(filtres) x\n${RAW}\n`);
      expect(out.map((f) => f.code)).not.toContain("deprecated-filters");
   });
});

describe("the `#` route's owned tags", () => {
   const GIVEN = `##! experimental.givens\n`;

   it("leaves a given's control keys alone", async () => {
      const out = await findings(
         `${GIVEN}given:\n  #(doc) Pick one\n  # label="Region" control="select" range_min=0 range_max=9 suggest { source="raw" dimension="a" }\n  REGION :: string is 'x'\n${RAW}\n`,
      );
      expect(out).toEqual([]);
   });

   it("warns given-control-unknown-key on a misspelled control", async () => {
      const out = await findings(
         `${GIVEN}given:\n  # lable="Region"\n  REGION :: string is 'x'\n${RAW}\n`,
      );
      expect(out).toEqual([
         expect.objectContaining({
            code: "given-control-unknown-key",
            severity: "warn",
            subject: "REGION",
         }),
      ]);
   });

   it("warns given-control-unknown-key on a key suggest does not read", async () => {
      const out = await findings(
         `${GIVEN}given:\n  # suggest { sorce="raw" dimension="a" }\n  REGION :: string is 'x'\n${RAW}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["given-control-unknown-key", "warn"],
      ]);
   });

   it("warns drill-unknown-key on a field's drill, and leaves to= and given= alone", async () => {
      const out = await findings(
         `${RAW} extend {\n  # drill { to="r" given="G" too="x" }\n  dimension: c is a\n}\n`,
      );
      expect(out).toEqual([
         expect.objectContaining({
            code: "drill-unknown-key",
            severity: "warn",
            subject: "raw.c",
         }),
      ]);
   });

   it("warns dashboard-unknown-key on the model's grid tag only", async () => {
      expect(
         (await findings(`## dashboard { colums=3 }\n${RAW}\n`)).map((f) => [
            f.code,
            f.severity,
         ]),
      ).toEqual([["dashboard-unknown-key", "warn"]]);
      // On a view, `# dashboard` is Malloy's render tag.
      expect(
         await findings(
            `${RAW} extend {\n  # dashboard { colums=3 }\n  view: v is { group_by: a }\n}\n`,
         ),
      ).toEqual([]);
   });

   it("leaves Malloy's render tags alone, and the author's own names under givens and query_metadata", async () => {
      const out = await findings(
         `## givens { REGION="x" } query_metadata.team="growth"\n${RAW} extend {\n  # label="A" bar_chart\n  view: v is { group_by: a }\n}\n`,
      );
      expect(out).toEqual([]);
   });

   it("leaves the artifact tag's keys to the report lint", async () => {
      expect(
         await findings(
            `## artifact { layout="grid" tiles=[] tittle="x" }\n${RAW}\n`,
         ),
      ).toEqual([]);
   });

   it("never fails the load", async () => {
      expect(PUBLISHER_ROUTES[""]?.ownedTags).toBeDefined();
      for (const tag of Object.values(PUBLISHER_ROUTES[""]?.ownedTags ?? {})) {
         expect(tag.enforcement).toBe("warn");
      }
   });
});

describe("##(text), retired", () => {
   it("fails the load with the exact ##(markdown) rewrite", async () => {
      expect(PUBLISHER_ROUTES.text?.deprecation).toBe("fail");
      const out = await findings(`##(text) "Some prose"\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: "text-retired",
            severity: "error",
            rewrite: 'write `##(markdown) "Some prose"`',
         }),
      ]);
   });

   it("loads once rewritten", async () => {
      expect(await findings(`##(markdown) "Some prose"\n${RAW}\n`)).toEqual([]);
   });

   it("fails as text-retired wherever it is written", async () => {
      const out = await findings(`#(text) prose\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: "text-retired",
            severity: "error",
            // `#(markdown)` is read only on the model: on a source, prose is
            // its description.
            rewrite: "write `#(doc) prose`",
         }),
      ]);
   });
});

describe("#(text) on a field", () => {
   it("is told to write #(doc), since #(markdown) is not read there either", async () => {
      const out = await findings(
         `${RAW} extend {\n  #(text) prose\n  dimension: c is a\n}\n`,
      );
      expect(out).toEqual([
         expect.objectContaining({
            code: "text-retired",
            severity: "error",
            rewrite: "write `#(doc) prose`",
         }),
      ]);
   });
});

describe("#(filter), on the registry (D1: malformed fails the load)", () => {
   it("reads a valid note on a source with no finding", async () => {
      expect(
         await findings(`#(filter) dimension=a type=equal required\n${RAW}\n`),
      ).toEqual([]);
   });

   it.each([
      [
         "a key it does not read",
         "#(filter) dimension=a type=equal colour=red",
         "filter-unknown-key",
      ],

      ["a bad value", "#(filter) dimension=a type=between", "filter-invalid"],
      [
         "a flag given a value",
         "#(filter) dimension=a type=equal required=true",
         "filter-unknown-key",
      ],
   ])("fails the load on %s", async (_what, note, code) => {
      const out = await findings(`${note}\n${RAW}\n`);
      expect(out.map((f) => [f.code, f.severity])).toContainEqual([
         code,
         "error",
      ]);
   });

   it("warns on a note read as written that is not tag properties, which still applies", async () => {
      const out = await findings(
         `#(filter) dimension=a.b type=equal\n${RAW}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["filter-unparseable", "warn"],
      ]);
   });

   it("fails filter-invalid on a note anywhere but a source", async () => {
      const out = await findings(
         `${RAW} extend {\n  #(filter) dimension=a type=equal\n  measure: n is count()\n}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["filter-invalid", "error"],
      ]);
   });
});

describe("notes on a query's output fields", () => {
   const query = (note: string) =>
      `${RAW}\nquery: q is raw -> {\n  ${note}\n  group_by: a\n}\n`;

   it("warns filter-invalid on the JSON filter-bar form", async () => {
      const out = await findings(query('#(filter) {"type": "Star"}'));
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["filter-invalid", "warn"],
      ]);
   });

   it("fails a retired #(text) as text-retired, told to remove it", async () => {
      const out = await findings(query("#(text) prose"));
      expect(out).toEqual([
         expect.objectContaining({ code: "text-retired", severity: "error" }),
      ]);
      expect(out[0]?.rewrite).toStartWith("remove it");
   });

   it.each(["#(agent-hidden)", "# agent-hidden"])(
      "warns agent-hidden-invalid on %s",
      async (mark) => {
         const out = await findings(query(mark));
         expect(out.map((f) => [f.code, f.severity])).toEqual([
            ["agent-hidden-invalid", "warn"],
         ]);
      },
   );
});

describe("a legacy agent-hidden spelling on a field", () => {
   it("warns agent-hidden-invalid, as the canonical spelling does", async () => {
      const out = await findings(
         `${RAW} extend {\n  # agent-hidden\n  dimension: c is a\n}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["agent-hidden-invalid", "warn"],
      ]);
   });
});

describe("a #(filter) the query path does not read", () => {
   it("fails filter-invalid on a block-form note, which never applied", async () => {
      const out = await findings(
         `#|(filter) dimension=a type=equal required\n|#\n${RAW}\n`,
      );
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["filter-invalid", "error"],
      ]);
      expect(out[0]?.rewrite).toContain("given:");
   });
});

describe("#(dbt) and #(ingest), retired for #(pipeline)", () => {
   const cases = [
      ["dbt", "dbt"],
      ["ingest", "dlt"],
   ] as const;

   it.each(cases)(
      "fails a note on #(%s) wherever it is written, with the #(pipeline) %s= rewrite",
      async (route, tool) => {
         expect(PUBLISHER_ROUTES[route]?.reserved).toBeUndefined();
         expect(deprecatedRouteCode(route)).toBe(`${route}-retired`);
         const rewrite = `write \`#(pipeline) ${tool}=…\`: dbt and dlt share the reserved \`#(pipeline)\` route, each by its own key, and nothing reads it yet`;
         const out = await findings(`##(${route}) on the model
#(${route}) unique_id="model.shop.orders"
${RAW} extend {
  #(${route}) on a field
  dimension: c is a
  view: v is {
    #(${route}) in a stage
    group_by: a
  }
}
`);
         expect(out).toHaveLength(4);
         for (const finding of out) {
            expect(finding).toMatchObject({
               code: `${route}-retired`,
               severity: "error",
               rewrite,
            });
            expect(finding.message).toMatch(
               new RegExp(`\`##?\\(${route}\\)\` is retired$`),
            );
         }
      },
   );

   it("loads a note on the reserved #(pipeline), unchecked", async () => {
      expect(PUBLISHER_ROUTES.pipeline?.reserved).toBe(true);
      expect(
         await findings(`##(pipeline) anything ="
#(pipeline) dbt="model.shop.orders"
${RAW} extend {
  #(pipeline) dlt="shop.orders"
  dimension: c is a
}
`),
      ).toEqual([]);
   });
});

describe("#(freshness), which no release reads", () => {
   it.each(["#(Freshness)", "# (freshness)", "#( freshness )"])(
      "fails as %s too",
      async (spelling) => {
         expect(await findings(`${spelling} max="1d"\n${RAW}\n`)).toEqual([
            expect.objectContaining({
               code: "freshness-key-unknown",
               severity: "error",
               message: expect.stringContaining(
                  "Publisher has no `#(freshness)` annotation",
               ),
            }),
         ]);
      },
   );

   it("only warns on #freshness, a tag with its space left out", async () => {
      const out = await findings(`#freshness\n${RAW}\n`);
      expect(out.map((f) => [f.code, f.severity])).toEqual([
         ["annotation-malformed-route", "warn"],
      ]);
   });

   it("fails on each declaration and in a stage, and says what to write", async () => {
      const out = await findings(`##(freshness) window="1h"
#(freshness)
${RAW} extend {
  #(freshness)max="1d"
  dimension: c is a
  #(freshness) max="1d"
  view: v is {
    #(freshness) max="1d"
    group_by: a
  }
}
#(freshness) max="1d"
query: q is raw -> { group_by: a }
`);
      expect(out).toHaveLength(6);
      for (const finding of out) {
         expect(finding).toMatchObject({
            code: "freshness-key-unknown",
            severity: "error",
            rewrite: expect.stringContaining("`#(materialize)`"),
         });
         expect(finding.message).toMatch(
            /is not read: Publisher has no `##?\(freshness\)` annotation$/,
         );
      }
   });

   it("leaves today's settings alone, and a bare tag of that name", async () => {
      expect(
         await findings(`## freshness.window="1h"
#(materialize) freshness.window="1h" freshness.max="2d" freshness.fallback="refuse"
source: stored is duckdb.sql("SELECT 1 AS a") extend {
  #(rollup) freshness.window="1h"
  measure: n is count()
  #(index) freshness.window="1h"
  dimension: c is a
  # freshness
  dimension: d is a
}
#(extract) into="lake.main.t" freshness.window="1h" freshness.max="2d"
source: kept is duckdb.sql("SELECT 1 AS a")
`),
      ).toEqual([]);
   });
});

describe("a bare tag named for a route, in a view's or query's stage", () => {
   it.each([
      ["dbt", "dbt-retired"],
      ["test", "test-invalid"],
      ["doc", "doc-invalid"],
      ["preaggregate", "rollup-invalid"],
      ["materialize", "materialize-invalid"],
   ])(
      "fails # %s in a view's stage and a query's stage, as on a source",
      async (word, code) => {
         const out = await findings(`${RAW} extend {
  view: v is {
    # ${word} x
    group_by: a
  }
}
query: q is raw -> {
  # ${word} x
  group_by: b
}
`);
         expect(out.map((f) => [f.code, f.severity])).toEqual([
            [code, "error"],
            [code, "error"],
         ]);
      },
   );

   it("leaves a renderer tag on a stage's output field alone", async () => {
      expect(
         await findings(`${RAW} extend {
  view: v is {
    # column { width=3 }
    # bar_chart
    group_by: a
  }
}
`),
      ).toEqual([]);
   });
});

describe("#(dbt) and #(ingest) in another case", () => {
   it.each([
      ["#(DBT) x", "dbt", "dbt"],
      ["#(Dbt) x", "dbt", "dbt"],
      ["##(DBT) x", "dbt", "dbt"],
      ["#(INGEST) x", "ingest", "dlt"],
      ["#(Ingest) x", "ingest", "dlt"],
   ])("fails %s as the retired route", async (note, route, tool) => {
      const out = await findings(`${note}\n${RAW}\n`);
      expect(out).toEqual([
         expect.objectContaining({
            code: `${route}-retired`,
            severity: "error",
         }),
      ]);
      expect(out[0]?.rewrite).toStartWith(`write \`#(pipeline) ${tool}=…\``);
   });

   it.each(["#(dbtt) x", "#(ingests) x"])(
      "warns on the near miss %s, pointing at #(pipeline)",
      async (note) => {
         const out = await findings(`${note}\n${RAW}\n`);
         expect(out).toEqual([
            expect.objectContaining({
               code: "annotation-near-miss",
               severity: "warn",
               rewrite: "write `#(pipeline)`",
            }),
         ]);
      },
   );
});

describe("text that only looks like #(dbt) or #(ingest)", () => {
   it.each([
      [
         "a string literal",
         `${RAW} extend {\n  dimension: c is '#(dbt) x #(ingest) y'\n}\n`,
      ],
      ["a line comment", `// #(dbt) x\n-- #(ingest) y\n${RAW}\n`],
      ["a block comment", `/* #(dbt) x\n#(ingest) y */\n${RAW}\n`],
      [
         "a bare tag whose word only starts with dbt",
         `# dbt_model\n# ingested\n${RAW}\n`,
      ],
   ])("has no finding in %s", async (_, text) => {
      expect(await findings(text)).toEqual([]);
   });
});

describe("a #@ line opening with dbt", () => {
   it("is no retired route, but #@ reads a closed key set (D1)", async () => {
      expect(
         (await findings(`#@ dbt foo\n${RAW}\n`)).map((f) => [
            f.code,
            f.severity,
         ]),
      ).toEqual([
         ["persist-unknown-key", "error"],
         ["persist-unknown-key", "error"],
      ]);
   });
});

describe("a #|( block note on a retired route", () => {
   it.each(["dbt", "ingest"])(
      "fails #|(%s) … |# as %s-retired",
      async (route) => {
         const out = await findings(
            `#|(${route})\n  unique_id="model.shop.orders"\n|#\n${RAW}\n`,
         );
         expect(out.map((f) => [f.code, f.severity])).toEqual([
            [`${route}-retired`, "error"],
         ]);
      },
   );
});
