// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { viewReadsOf } from "./extract_view_reads";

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

   it("reads no view for a query that calls none", async () => {
      expect(await reads("plain")).toEqual([]);
   });
});
