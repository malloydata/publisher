// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query runs only in its build: a query rooted at it, by
 * `queryName`, by an ad-hoc `run:` that starts from it (an arrow, a
 * refinement, a backquoted name), or by a selective import's rename of it,
 * is refused with a 400 `EXTRACT_QUERY_NOT_RUNNABLE`. Any other query,
 * including one over the extract query's own origin, is not.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   ExtractUnavailableError,
   internalErrorToHttpError,
} from "../../errors";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   extractQueryNames,
   extractQueryNotRunnable,
   rootedExtractQuery,
   type ExtractQueryRef,
} from "./extract_query_guard";

const SALES = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is duckdb.table('src') -> { select: id, name }
source: s is duckdb.table('src') extend { measure: n is count() }
`;
const RENAMED = `import { oe is orders_extract, s } from "sales.malloy"
query: other is s -> { group_by: name }
`;

let connection: DuckDBConnection;
let runtime: Runtime;
const contentsOf = async (url: string) =>
   (
      (await runtime.loadModel(new URL(url)).getModel()) as unknown as {
         _modelDef: { contents: Record<string, unknown> };
      }
   )._modelDef.contents;

beforeAll(async () => {
   connection = new DuckDBConnection("duckdb", ":memory:");
   await connection.runSQL("CREATE TABLE src AS SELECT 1 AS id, 'a' AS name");
   runtime = new Runtime({
      urlReader: {
         readURL: async (url: URL) =>
            url.pathname.endsWith("sales.malloy") ? SALES : RENAMED,
      },
      connections: { lookupConnection: async () => connection },
   });
});
afterAll(async () => connection.close());

async function refsAndNames(url: string) {
   const sales = await contentsOf(testFileURL("pkg", "sales.malloy"));
   const refs: ExtractQueryRef[] = [
      {
         queryName: "orders_extract",
         modelPath: "sales.malloy",
         target: "credible.orders",
         def: sales.orders_extract,
      },
   ];
   return extractQueryNames(await contentsOf(url), refs);
}

describe("a query rooted at an extract query", () => {
   it("is found by queryName and in every ad-hoc form", async () => {
      const names = await refsAndNames(testFileURL("pkg", "sales.malloy"));
      for (const request of [
         { queryName: "orders_extract" },
         { query: "run: orders_extract" },
         { query: "run: orders_extract -> { aggregate: c is count() }" },
         { query: "run: orders_extract + { limit: 1 }" },
         { query: "run: `orders_extract`" },
         { query: "query: q is orders_extract -> { select: id }\nrun: q" },
         // A line comment ends only at a line feed or the end of the text:
         // before a bare carriage return, `--` is two minus signs and `//`
         // no comment, so what follows is code.
         { query: "run: s -> { aggregate: n } --x\r run: orders_extract" },
         { query: "run: s -> { aggregate: n } //x\r run: orders_extract" },
         {
            query: "source: t is s extend { dimension: d is 1 --1\r } run: orders_extract",
         },
         {
            query: "source: t is s extend { dimension: d is 1 //1\r } run: orders_extract",
         },
         // The review's two queries, exactly.
         {
            query: "source: s is orders extend { dimension: d is 1 --1\r } run: orders_extract",
         },
         {
            query: "source: s is orders extend { dimension: d is 1 //1\r } run: orders_extract",
         },
         // Malloy runs the last run:, so a first one hides nothing.
         { query: "run: s -> { aggregate: n }\nrun: orders_extract" },
      ]) {
         expect([
            request,
            rootedExtractQuery(request, names)?.queryName,
         ]).toEqual([request, "orders_extract"]);
      }
   });

   it("is found by a selective import's rename", async () => {
      const names = await refsAndNames(testFileURL("pkg", "renamed.malloy"));
      expect([...names.keys()]).toEqual(["oe"]);
      expect(
         rootedExtractQuery({ query: "run: oe -> { select: id }" }, names),
      ).toBeDefined();
      expect(rootedExtractQuery({ queryName: "oe" }, names)).toBeDefined();
      // A query of the same model over the extract's origin source is not.
      expect(rootedExtractQuery({ queryName: "other" }, names)).toBeUndefined();
   });

   it("leaves every other query alone, the origin's own source included", async () => {
      const names = await refsAndNames(testFileURL("pkg", "sales.malloy"));
      for (const request of [
         { query: "run: s -> { aggregate: n }" },
         { query: "run: s -> { select: id, name }" },
         { sourceName: "s", queryName: "orders_extract" },
         // A name in a string or a comment is no reference.
         {
            query: "run: s -> { aggregate: n; where: name = 'orders_extract' }",
         },
         {
            query: 'run: s -> { aggregate: n; where: name = "orders_extract" }',
         },
         { query: "// orders_extract\nrun: s -> { aggregate: n }" },
         { query: "-- orders_extract\nrun: s -> { aggregate: n }" },
         { query: "/* run: orders_extract */ run: s -> { aggregate: n }" },
      ]) {
         expect(rootedExtractQuery(request, names)).toBeUndefined();
      }
      expect(extractQueryNames({}, [])).toEqual(new Map());
   });

   it("is refused 400 EXTRACT_QUERY_NOT_RUNNABLE, naming the target, never retried", () => {
      const error = extractQueryNotRunnable({
         queryName: "orders_extract",
         modelPath: "sales.malloy",
         target: "credible.orders",
      });
      expect(error).toBeInstanceOf(ExtractUnavailableError);
      expect(error.reason).toBe("EXTRACT_QUERY_NOT_RUNNABLE");
      expect(error.message).toContain(
         "its query runs only in its build; read it through its target's .table()",
      );
      expect(internalErrorToHttpError(error).status).toBe(400);
      expect(error.details()).toEqual({
         target: "credible.orders",
         queryName: "orders_extract",
         modelPath: "sales.malloy",
      });
   });
});
