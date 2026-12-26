// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { refusingDeclarations } from "./refusing_declarations";

const duckdb = new DuckDBConnection("duckdb");
afterAll(() => duckdb.close());

async function held(model: string, packageFallback?: string) {
   const runtime = new Runtime({
      urlReader: { readURL: async () => model },
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const compiled = await runtime.getModel(new URL(testFileURL("m.malloy")));
   return refusingDeclarations(
      "m.malloy",
      compiled._modelDef,
      packageFallback,
   ).map((one) =>
      "sourceID" in one ? one.name : `${one.modelPath}#${one.name}`,
   );
}

const BASE = `source: orders is duckdb.sql("SELECT 1 AS id") extend { measure: n is count() }
`;
const REFUSE = "freshness.fallback=refuse";

describe("the sources that are never answered live, with no plan", () => {
   it("are those that declare it on themselves, a rollup, a view or a query", async () => {
      expect(
         await held(`${BASE}
#(materialize) ${REFUSE}
source: whole is orders -> { group_by: id }
source: rolled is orders extend {
  #(rollup) grain=["id"] ${REFUSE}
  measure: total is id.sum()
}
source: viewed is orders extend {
  #(materialize) ${REFUSE}
  view: by_id is { group_by: id }
}
source: asked_of is duckdb.sql("SELECT 2 AS id")
#(materialize) ${REFUSE}
query: asked is asked_of -> { group_by: id }
#(materialize)
source: may_be_live is orders -> { group_by: id }
`),
      ).toEqual(["asked_of", "rolled", "viewed", "whole"]);
   });

   it("hold a stored query over a table or SQL text by its name in the file", async () => {
      expect(
         await held(`#(materialize) ${REFUSE}
query: asked is duckdb.sql("SELECT 1 AS id") -> { group_by: id }
#(materialize)
query: may_be_live is duckdb.sql("SELECT 2 AS id") -> { group_by: id }
`),
      ).toEqual(["m.malloy#asked"]);
   });

   it("follow the package where a declaration says nothing itself", async () => {
      const model = `${BASE}
#(materialize)
source: silent is orders -> { group_by: id }
#(materialize) freshness.fallback=live
source: live is orders -> { group_by: id }
`;
      expect(await held(model, "refuse")).toEqual(["silent"]);
      expect(await held(model)).toEqual([]);
   });
});
