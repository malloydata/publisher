// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The render-tag targets are printed by Malloy's `queryToMalloy` from a
 * `Malloy.Query`, where they were once written as text with every name
 * backtick-quoted. Differential: for each awkward name the text each way
 * prints, and both compile to the same SQL. The printed text is internal (the
 * check prepares it; findings carry the label), so a name that is now bare is
 * a cosmetic difference only.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { queryToMalloy } from "@malloydata/malloy-interfaces";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import {
   identifier,
   MALLOY_BARE_KEYWORDS,
   MALLOY_STATEMENT_KEYWORDS,
   quotedIdentifier,
   quotedPath,
   stringLiteral,
} from "../core/malloy_text";
import { testFileURL } from "../../test_helpers/test_file_url";
import { renderTagTargets } from "./render_tag_targets";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function sqlOf(model: string, query: string): Promise<string> {
   const url = testFileURL("m.malloy");
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map([[url, model]])),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   return runtime.loadModel(new URL(url)).loadQuery(query).getSQL();
}

/**
 * Each name, the old text (every name quoted) and the text Malloy prints:
 * bare for a plain name that is no reserved word, which includes the
 * statement keywords (`select`, `index`, `run`), quoted otherwise.
 */
const NAMES: { name: string; query: string; view: string }[] = [
   {
      name: "orders",
      query: "run: orders",
      view: "run: orders -> orders",
   },
   {
      name: "select",
      query: "run: select",
      view: "run: select -> select",
   },
   {
      name: "index",
      query: "run: index",
      view: "run: index -> index",
   },
   { name: "run", query: "run: run", view: "run: run -> run" },
   {
      name: "source",
      query: "run: `source`",
      view: "run: `source` -> `source`",
   },
   {
      name: "count",
      query: "run: `count`",
      view: "run: `count` -> `count`",
   },
   { name: "all", query: "run: `all`", view: "run: `all` -> `all`" },
   { name: "Date", query: "run: `Date`", view: "run: `Date` -> `Date`" },
   {
      name: "my col",
      query: "run: `my col`",
      view: "run: `my col` -> `my col`",
   },
   {
      name: "gated-source",
      query: "run: `gated-source`",
      view: "run: `gated-source` -> `gated-source`",
   },
   { name: "a`b", query: "run: `a\\`b`", view: "run: `a\\`b` -> `a\\`b`" },
   { name: "a\\", query: "run: `a\\\\`", view: "run: `a\\\\` -> `a\\\\`" },
   { name: "çødé", query: "run: `çødé`", view: "run: `çødé` -> `çødé`" },
   { name: "1st", query: "run: `1st`", view: "run: `1st` -> `1st`" },
];

describe("renderTagTargets prints with queryToMalloy", () => {
   for (const { name, query, view } of NAMES) {
      it(`prints ${JSON.stringify(name)} and compiles as the old text did`, async () => {
         const targets = renderTagTargets(
            [{ name, annotations: [{}] }],
            [{ name, views: [{ name, annotations: [{}] }] }],
         );
         expect(targets).toEqual([
            { label: name, queryString: query },
            { label: `${name} -> ${name}`, queryString: view },
         ]);

         const q = quotedIdentifier(name);
         const oldQuery = `run: ${q}`;
         const oldView = `run: ${q} -> ${q}`;
         const base = "duckdb.sql('select 1 as one')";
         const sourceModel = `source: ${q} is ${base} extend { view: ${q} is { group_by: one } }`;
         const queryModel = `source: base is ${base}\nquery: ${q} is base -> { group_by: one }`;
         expect(await sqlOf(sourceModel, view)).toBe(
            await sqlOf(sourceModel, oldView),
         );
         expect(await sqlOf(queryModel, query)).toBe(
            await sqlOf(queryModel, oldQuery),
         );
      });
   }

   it("skips an unannotated query or view", () => {
      expect(
         renderTagTargets(
            [{ name: "q" }, { name: "r", annotations: [] }],
            [{ name: "s", views: [{ name: "v" }] }, { views: [] }],
         ),
      ).toEqual([]);
   });
});

describe("queryToMalloy and Publisher's quoter agree", () => {
   const printedName = (name: string) =>
      queryToMalloy({ definition: { kind: "query_reference", name } }).slice(
         "run: ".length,
      );

   it("quotes a plain word iff MALLOY_BARE_KEYWORDS has it", () => {
      const words = new Set(
         [...MALLOY_BARE_KEYWORDS, ...MALLOY_STATEMENT_KEYWORDS].flatMap(
            (w) => [w, `${w}s`, w.toUpperCase()],
         ),
      );
      const disagree: string[] = [];
      for (const word of words) {
         const quoted = printedName(word).startsWith("`");
         if (quoted !== MALLOY_BARE_KEYWORDS.has(word.toLowerCase())) {
            disagree.push(word);
         }
      }
      expect(disagree).toEqual([]);
   });

   it("prints a name as identifier() does, except a statement keyword it leaves bare", () => {
      for (const word of [
         "orders",
         "count",
         "my col",
         "a`b",
         "a\\",
         "çødé",
         "1st",
         "a\nb",
      ]) {
         expect(printedName(word)).toBe(identifier(word));
      }
      // identifier() quotes a statement keyword for the `name:` contexts
      // (a `type:` field, a named argument); a query reference has none.
      expect(printedName("select")).toBe("select");
      expect(identifier("select")).toBe("`select`");
   });

   it("prints a join path that compiles as quotedPath's", async () => {
      const model = `
source: c is duckdb.sql(${stringLiteral(`select 1 as id, 'east' as "my region"`)}) extend { primary_key: id }
source: o is duckdb.sql('select 1 as cid') extend { join_one: \`my join\` is c on cid = \`my join\`.id }
`;
      const query: Malloy.Query = {
         definition: {
            kind: "arrow",
            source: { kind: "source_reference", name: "o" },
            view: {
               kind: "segment",
               operations: [
                  {
                     kind: "group_by",
                     name: "v",
                     field: {
                        expression: {
                           kind: "field_reference",
                           name: "my region",
                           path: ["my join"],
                        },
                     },
                  },
               ],
            },
         },
      };
      const printed = queryToMalloy(query);
      expect(printed).toBe(
         "run: o -> { group_by: v is `my join`.`my region` }",
      );
      expect(await sqlOf(model, printed)).toBe(
         await sqlOf(
            model,
            `run: o -> { group_by: v is ${quotedPath(["my join", "my region"])} }`,
         ),
      );
   });
});
