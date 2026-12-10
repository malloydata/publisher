// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N5: a sourceID is `<declared name>@<file URL>`, built by string, and Malloy
 * exports no parser for it. A backquoted name holding `@` keeps it, so
 * `split("@")[0]` and Publisher's regexes read different names.
 *
 * Malloy issue: none filed yet.
 * When this fails (the shape changes, or Malloy exports `parseSourceID` and
 * `mkSourceID`), delete Publisher's string parsing and building of sourceIDs
 * (`source_id.ts` and the `split("@")` sites) for the exported pair.
 */

import { Runtime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL, testSourceID } from "../test_helpers/test_file_url";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("N5: the sourceID string", () => {
   it("joins the declared name and the file URL with @, keeping an @ in the name", async () => {
      const model = await new Runtime({
         connection: conn,
         urlReader: {
            readURL: async () =>
               'source: base_t is duckdb.sql("select 1 as id")\nsource: `a@b` is base_t',
         },
      })
         .loadModel(new URL(testFileURL("pkg", "m.malloy")))
         .getModel();
      const ids = Object.fromEntries(
         Object.entries(model._modelDef.contents).map(([name, def]) => [
            name,
            (def as { sourceID?: string }).sourceID,
         ]),
      );
      expect(ids).toEqual({
         base_t: testSourceID("base_t", "pkg", "m.malloy"),
         "a@b": testSourceID("a@b", "pkg", "m.malloy"),
      });
   });
});
