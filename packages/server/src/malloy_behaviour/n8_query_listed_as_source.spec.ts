// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N8: `modelDefToModelInfo` lists an exported `query:` as an entry of kind
 * `source`, and `sourceDefToSourceInfo`, which describes one source alone, is
 * exported from `@malloydata/malloy`.
 *
 * Malloy issue: none filed yet.
 * Publisher's `source_extraction.ts collectSourceInfos` widens `exports` to
 * reach `modelDefToModelInfo`, under a comment that `sourceDefToSourceInfo` is
 * not exported, so its `sourceInfos` lists named queries as sources. The fix
 * (map each source through `sourceDefToSourceInfo`) needs no Malloy change;
 * this pins the two facts it rests on.
 */

import {
   modelDefToModelInfo,
   SingleConnectionRuntime,
   sourceDefToSourceInfo,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("N8: model info for a model with a named query", () => {
   it("lists the query as a source, and the one-source describer is exported", async () => {
      const md = (
         await new SingleConnectionRuntime({ connection: conn })
            .loadModel(
               `source: tbl is duckdb.sql("select 1 as id")
query: q1 is tbl -> { group_by: id }`,
            )
            .getModel()
      )._modelDef;
      expect(
         modelDefToModelInfo(md).entries.map((e) => `${e.kind}:${e.name}`),
      ).toEqual(["source:tbl", "source:q1"]);
      expect(typeof sourceDefToSourceInfo).toBe("function");
   });
});
