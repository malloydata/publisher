// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N1: one file gets two URL spellings in Malloy's own identities. A model
 * compiled as the root keeps its URL as given (encoded, `sp%20ace`); the same
 * file reached through an `import` is named by `decodeURI` of that URL
 * (`sp ace`). So a declaration's `sourceID` differs by how the file was
 * reached, though `readURL` is asked for the encoded URL both times.
 *
 * Malloy issue: none filed yet.
 * When this fails (Malloy names every document by one spelling), delete
 * Publisher's URL normalizers that reconcile the two: `FileImports`, `fileKey`,
 * `sameFileURL`, `hrefOf`, `canonicalUrl` and `sameFile` (build_plan.ts).
 */

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../test_helpers/test_file_url";

const X = testFileURL("pkg", "sp ace", "x.malloy");
const ROOT = testFileURL("pkg", "sp ace", "root.malloy");

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const files = new InMemoryURLReader(
   new Map([
      [X, `source: innr is duckdb.sql("select 1 as id")`],
      [ROOT, `import "x.malloy"\nsource: own is duckdb.sql("select 2 as id")`],
   ]),
);
const asked: string[] = [];
const runtime = new Runtime({
   urlReader: {
      readURL: (url: URL) => {
         asked.push(url.href);
         return files.readURL(url);
      },
   },
   connections: new FixedConnectionMap(new Map([["duckdb", conn]]), "duckdb"),
});

async function sourceIDs(url: string): Promise<Record<string, string>> {
   const md = (await runtime.loadModel(new URL(url)).getModel())._modelDef;
   return Object.fromEntries(
      Object.entries(md.contents).map(([name, def]) => [
         name,
         (def as { sourceID?: string }).sourceID ?? "",
      ]),
   );
}

describe("N1: a file's URL spelling depends on how it was reached", () => {
   it("keeps the root encoded and decodes an import", async () => {
      asked.length = 0;
      expect(X).toContain("sp%20ace");
      expect(await sourceIDs(X)).toEqual({ innr: `innr@${X}` });
      expect(asked).toEqual([X]);

      asked.length = 0;
      expect(await sourceIDs(ROOT)).toEqual({
         innr: `innr@${decodeURI(X)}`,
         own: `own@${ROOT}`,
      });
      expect(asked).toEqual([ROOT, X]);
   });
});
