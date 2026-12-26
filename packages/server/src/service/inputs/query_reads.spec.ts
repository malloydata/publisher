// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type ModelMaterializer, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import type {
   ContractRelease,
   InputContract,
   VersionContract,
} from "./contract";
import { liveReads } from "./query_reads";
import { type CompiledQuery, relationsReached } from "./refusal";

const MODEL = testFileURL("/m.malloy");
const ONES = "SELECT 1 AS id";
const FILES: Record<string, string> = {
   [MODEL]: `source: ones is duckdb.sql("${ONES}")
source: things is duckdb.table('things') extend {
  join_one: o is ones on id = o.id
}`,
};

let connection: DuckDBConnection;
let model: ModelMaterializer;
beforeAll(async () => {
   connection = new DuckDBConnection("duckdb", ":memory:");
   await connection.runSQL("CREATE TABLE things AS SELECT 1 AS id");
   model = new Runtime({
      urlReader: { readURL: async (url: URL) => FILES[url.toString()] },
      connections: { lookupConnection: async () => connection },
   }).loadModel(new URL(MODEL));
});
afterAll(() => connection.close());

async function compile(malloy: string): Promise<CompiledQuery> {
   const prepared = (await model.loadQuery(malloy).getPreparedQuery()) as {
      _query: unknown;
      _modelDef: { contents: Record<string, unknown> };
   };
   return { query: prepared._query, contents: prepared._modelDef.contents };
}

describe("liveReads", () => {
   const held = (input: Partial<InputContract>): InputContract => ({
      connectionName: "duckdb",
      handle: "things",
      kind: "table",
      origin: "inferred",
      columns: [],
      ...input,
   });
   const settings = {
      tableOf: (_: string, handle: string) => `bound.${handle}`,
      isStored: (_: string, handle: string) => handle === "addr",
   };

   it("names each input as its database is asked for it, and leaves out what the query does not reach", async () => {
      const compiled = await compile("run: things -> { select: id }");
      const sqlHandle = [...relationsReached(compiled.query, compiled.contents)]
         .map((key) => (JSON.parse(key) as [string, string])[1])
         .find((handle) => handle.startsWith("sql:")) as string;
      const contract = {
         inputs: [
            held({}),
            held({ kind: "sql", handle: sqlHandle, selectStr: ONES }),
            held({ handle: "others" }),
            held({ connectionName: "wh" }),
         ],
      } as unknown as VersionContract;
      expect(
         liveReads(compiled, contract, settings).inputs.map(({ name }) => name),
      ).toEqual([
         { connectionName: "duckdb", kind: "table", asked: "things" },
         { connectionName: "duckdb", kind: "sql", asked: ONES },
      ]);
   });

   it("asks for the table that a virtual handle is bound to", () => {
      const capturedBy = { publisher: "0.30.0" } as ContractRelease;
      const input = held({ kind: "virtual", handle: "h", origin: "declared" });
      const query = {
         structRef: { type: "virtual", name: "h", connection: "duckdb" },
      };
      expect(
         liveReads(
            { query, contents: undefined },
            { inputs: [input], capturedBy } as unknown as VersionContract,
            settings,
         ).inputs,
      ).toEqual([
         {
            name: { connectionName: "duckdb", kind: "table", asked: "bound.h" },
            contract: input,
            capturedBy,
         },
      ]);
   });

   it("tells of a relation that is neither an input nor a stored table", () => {
      const relation = (name: string) => ({
         type: "virtual",
         name,
         connection: "duckdb",
         fields: [],
      });
      const query = {
         structRef: { ...relation("addr"), fields: [relation("late")] },
      };
      expect(
         liveReads(
            { query, contents: undefined },
            { inputs: [] } as unknown as VersionContract,
            settings,
         ),
      ).toEqual({
         inputs: [],
         outside: [{ connectionName: "duckdb", handle: "late" }],
      });
   });
});
