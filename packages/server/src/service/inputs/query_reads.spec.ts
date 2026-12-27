// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type ModelMaterializer, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import { inputKey } from "../model/ir/column_reads";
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

describe("the relations of a build", () => {
   /** A model whose sources read `raw`, `side` and `other`; `a` is stored. */
   const table = (name: string) => ({
      type: "table",
      name,
      tablePath: name,
      connection: "wh",
      fields: [],
   });
   const over = (structRef: unknown) => ({
      type: "query",
      structRef,
      pipeline: [],
   });
   const source = (sourceID: string, query: unknown, rest: object = {}) => ({
      type: "query_source",
      connection: "wh",
      fields: [] as unknown[],
      sourceID,
      query,
      ...rest,
   });
   const raw = over(table("raw"));
   /** Its `extend` joins a table, and a source that is not stored. */
   const a = source("a@m", raw, {
      persistent: true,
      fields: [
         { ...table("side"), join: "one" },
         { ...source("live@m", over(table("under"))), join: "one" },
      ],
   });
   const read = (root: unknown, contents: object, build?: boolean) =>
      [
         ...relationsReached(root, contents as Record<string, unknown>, {
            build,
         }),
      ]
         .map((key) => (JSON.parse(key) as string[])[1])
         .sort();

   it("leave out what a stored source was built from, and keep what it joins", () => {
      const b = source("b@m", over("a"), { persistent: true });
      expect(read(b, { a, b }, true)).toEqual(["side", "under"]);
      expect(read(b, { a, b })).toEqual(["raw", "side", "under"]);
   });

   it("are those of the source being built, stored itself, by its struct or its name", () => {
      expect(read(a, { a }, true)).toEqual(["raw", "side", "under"]);
      const again = { ...a, fields: [{ structRef: "a" }] };
      expect(read(again, { a: { ...a } }, true)).toEqual([
         "raw",
         "side",
         "under",
      ]);
   });

   it("keep an input that a copy which is not stored reads too", () => {
      const copy = source("c@m", raw);
      const b = source("b@m", over("a"), {
         persistent: true,
         fields: [{ ...copy, join: "one" }],
      });
      expect(read(b, { a, b }, true)).toEqual(["raw", "side", "under"]);
   });

   it("leave out the SQL of a stored .sql() source and what its text reads", () => {
      const sql = {
         type: "sql_select",
         name: "s",
         connection: "wh",
         sourceID: "s@m",
         persistent: true,
         selectSegments: [table("raw")],
         fields: [],
      };
      const b = source("b@m", over("s"));
      expect(read(b, { s: sql, b }, true)).toEqual([]);
      expect(read(b, { s: { ...sql, persistent: false }, b }, true)).toEqual([
         "raw",
         "sql:s",
      ]);
   });
});

describe("an SQL text with a source inside it that is read from its table", () => {
   const text = (name: string, inside: string, around = "SELECT * FROM (") => ({
      type: "sql_select",
      name,
      connection: "wh",
      fields: [],
      selectSegments: [
         { sql: around },
         { type: "table", tablePath: inside, connection: "wh", fields: [] },
         { sql: ")" },
      ],
   });
   const read = (now: object, ...written: object[]) =>
      [
         ...relationsReached({ structRef: now }, undefined, {
            asWritten: {
               query: written.map((structRef) => ({ structRef })),
               contents: undefined,
            },
         }),
      ]
         .map((key) => (JSON.parse(key) as string[])[1])
         .sort();

   it("is what its author wrote, beside the table", () => {
      expect(read(text("now", "built"), text("then", "raw"))).toEqual([
         "built",
         "sql:then",
      ]);
   });

   it("is each of the author's texts that has the same words", () => {
      expect(
         read(text("now", "built"), text("one", "raw"), text("two", "other")),
      ).toEqual(["built", "sql:one", "sql:two"]);
   });

   it("is itself where the author wrote no such text, or on another connection", () => {
      const now = text("now", "built");
      const own = ["built", "sql:now"];
      expect(read(now, text("then", "raw", "SELECT id FROM ("))).toEqual(own);
      expect(read(now, { ...text("then", "raw"), connection: "db" })).toEqual(
         own,
      );
   });
});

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

   it.each([
      ["0.30.1", []],
      ["0.31.0", [{ connectionName: "duckdb", handle: "own" }]],
   ])(
      "tells of what an extract's own query reads by the release of the contract: %s",
      (publisher, outside) => {
         const compiled = {
            query: { structRef: "none" },
            contents: undefined,
            inputs: [inputKey("duckdb", "own")],
         };
         const contract = { inputs: [], capturedBy: { publisher } };
         expect(
            liveReads(
               compiled,
               contract as unknown as VersionContract,
               settings,
            ),
         ).toEqual({ inputs: [], outside });
      },
   );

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
