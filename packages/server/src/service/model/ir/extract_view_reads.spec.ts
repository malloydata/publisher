// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import {
   argumentReadsOf,
   sourceReadsOf,
   viewReadsOf,
} from "./extract_view_reads";
import { readPreparedQuery } from "./prepared_query";

const MODEL = `
source: other_base is duckdb.sql("select 1 as id, 2 as amount") extend {
  view: by__id is { group_by: id }
}
source: v is duckdb.sql("select 1 as id, 2 as amount") extend {
  measure: total is amount.sum()
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}
source: ve is v extend {}
source: star is duckdb.sql("select 1 as id, 2 as amount") extend {
  view: all_rows is { select: * }
}
source: s3 is duckdb.sql("select 1 as id") extend {
  join_one: j is star -> all_rows on id = j.id
}
source: inherits is other_base extend {}
source: s_query is v -> by__id
source: s_ext is v extend { measure: z is count() } -> by__id
source: s2 is duckdb.sql("select 1 as id") extend {
  join_one: j is v -> by__id on id = j.id
}
query: exact is v -> by__id
query: later is v -> by__id -> { group_by: id }
query: inline_ext is v extend { measure: z is count() } -> by__id
query: nested is v -> { nest: by__id } -> { group_by: id is by__id.id }
query: through_ext is ve -> by__id
query: other_view is inherits -> by__id
query: view_in_view is v -> w
query: from_query_source is s_query -> { group_by: id }
query: from_ext_source is s_ext -> { group_by: id }
query: join_source is s2 -> { group_by: id, jid is j.id }
query: join_inline is v -> { extend: { join_one: j is v -> by__id on id = j.id } group_by: id, jid is j.id }
query: plain is v -> { group_by: id }
query: star_exact is star -> all_rows
query: star_nested is star -> { nest: all_rows } -> { group_by: id is all_rows.id }
query: star_joined is s3 -> { group_by: id, jid is j.id }
`;

describe("viewReadsOf", () => {
   const connection = new DuckDBConnection("duckdb");
   afterAll(async () => {
      await connection.close();
   });
   const contents = (async () => {
      const runtime = new SingleConnectionRuntime({ connection });
      const model = await runtime.loadModel(MODEL).getModel();
      return model._modelDef.contents as Record<string, unknown>;
   })();
   const reads = async (query: string) =>
      viewReadsOf(await contents, query)?.map(
         (r) =>
            `${r.source}.${r.view}:${r.head ? "head" : ""}${r.other ? "other" : ""}`,
      );

   it("reads a call at the head, alone or before later stages, as the head", async () => {
      expect(await reads("exact")).toEqual(["v.by__id:head"]);
      expect(await reads("later")).toEqual(["v.by__id:head"]);
   });

   it("names a call through an extension by the view's declaring source", async () => {
      expect(await reads("through_ext")).toEqual(["v.by__id:head"]);
   });

   it("reads a same-named view of another base as that base's", async () => {
      expect(await reads("other_view")).toEqual(["other_base.by__id:head"]);
   });

   it("reads every other way of reaching a view as other than a head call", async () => {
      for (const query of [
         "nested",
         "from_query_source",
         "from_ext_source",
         "join_source",
         "join_inline",
      ]) {
         expect(await reads(query)).toEqual(["v.by__id:other"]);
      }
   });

   it("reads a view another view calls, at the head of the calling view", async () => {
      expect(await reads("view_in_view")).toContain("v.by__id:head");
   });

   it("reads an inline extension's call of a view", async () => {
      expect((await reads("inline_ext"))?.[0]).toMatch(/^v\.by__id:/);
   });

   it("locates a { select: * } view, at the head and any other way", async () => {
      expect(await reads("star_exact")).toEqual(["star.all_rows:head"]);
      expect(await reads("star_nested")).toEqual(["star.all_rows:other"]);
      expect(await reads("star_joined")).toEqual(["star.all_rows:other"]);
   });

   it("marks a view whose stages carry no location inside its text as unlocated", () => {
      const at = (line: number, from: number, to: number) => ({
         url: "m",
         range: {
            start: { line, character: from },
            end: { line, character: to },
         },
      });
      const contents = {
         v: {
            type: "table",
            location: at(1, 0, 90),
            fields: [
               {
                  type: "turtle",
                  name: "blind",
                  location: at(1, 10, 40),
                  pipeline: [{ type: "project", queryFields: [] }],
               },
            ],
         },
         q: {
            type: "query",
            structRef: "v",
            pipeline: [{ type: "project", queryFields: [] }],
         },
      };
      expect(viewReadsOf(contents, "q")).toEqual([
         {
            source: "v",
            view: "blind",
            head: false,
            other: false,
            unlocated: true,
         },
      ]);
   });

   it("reads no view for a query that calls none", async () => {
      expect(await reads("plain")).toEqual([]);
   });
});

const parameters = (raw: string) => `##! experimental { parameters }
source: raw is ${raw}
source: unread(cat::string is 'Z') is duckdb.table('information_schema.schemata')
source: s(cat::string is 'A') is raw extend { where: category = cat }
source: y is s(cat is 'B') extend { measure: n is count() }
source: d is s(cat is 'B') -> { group_by: id }
source: e is d extend { dimension: k is id }
source: dj is raw extend { join_cross: b is s(cat is 'B') extend { dimension: k is 1 } }
source: j is s extend { join_cross: b is s(cat is 'B') }
query: at_default is s -> { group_by: id }
query: equal is s(cat is 'A') -> { group_by: id }
query: other is s(cat is 'B') -> { group_by: id }
query: extension is y -> { group_by: id }
query: inline is s(cat is 'B') extend { dimension: k is id } -> { group_by: k }
query: inline_default is s extend { dimension: k is id } -> { group_by: k }
query: inline_join is raw extend { join_cross: b is s(cat is 'B') extend { dimension: k is 1 } } -> { group_by: id, k is b.id }
query: named_join is dj -> { group_by: id, k is b.id }
query: inside is d -> { group_by: id }
query: inside_extension is e -> { group_by: k }
query: joined is j -> { group_by: id, k is b.id }
query: join_unused is j -> { group_by: id }
query: later is other -> { group_by: id }
`;

for (const [over, raw] of [
   ["a query", `duckdb.sql("select 1 as id, 'A' as category")`],
   [
      "a table",
      "duckdb.table('information_schema.tables') extend { dimension: id is 1, category is table_name }",
   ],
])
   describe(`argumentReadsOf, over ${over}`, () => {
      const connection = new DuckDBConnection("duckdb");
      afterAll(async () => {
         await connection.close();
      });
      const model = new SingleConnectionRuntime({ connection }).loadModel(
         parameters(raw),
      );
      const reads = async (query: string) =>
         argumentReadsOf(
            await readPreparedQuery(model.loadQueryByName(query)),
            (await model.getModel())._modelDef,
         );
      const B = { source: "s", arguments: ["cat"], within: [] };

      it("reads no argument where a query passes the default, or none", async () => {
         expect(await reads("at_default")).toEqual([]);
         expect(await reads("equal")).toEqual([]);
         expect(await reads("inline_default")).toEqual([]);
      });

      for (const query of [
         "other",
         "extension",
         "inline",
         "inline_join",
         "named_join",
         "joined",
         "later",
      ]) {
         it(`names the source and its parameter: ${query}`, async () => {
            expect(await reads(query)).toEqual([B]);
         });
      }

      it("names the sources a read is inside", async () => {
         expect(await reads("inside")).toEqual([{ ...B, within: ["d"] }]);
         const [inside] = await reads("inside_extension");
         expect(inside).toMatchObject({ source: "s", arguments: ["cat"] });
         expect(inside.within).toContain("d");
      });

      it("leaves out a join the query does not use", async () => {
         expect(await reads("join_unused")).toEqual([]);
      });

      it("says which query reads each source, and which one a source computes", async () => {
         const modelDef = (await model.getModel())._modelDef;
         const [own, ...inner] = sourceReadsOf(
            await readPreparedQuery(model.loadQueryByName("inside_extension")),
            modelDef,
         );
         expect(own.reads).toHaveLength(1);
         expect(own.reads[0]).toMatchObject({ is: ["e", "d"], runs: 1 });
         expect(inner[0].reads[0].is[0]).toBe("s");
      });
   });
