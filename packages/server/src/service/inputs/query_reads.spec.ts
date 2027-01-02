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
import { liveReads, ReachedSqlLists, sqlReached } from "./query_reads";
import { relationsReached } from "./refusal";

const MODEL = testFileURL("/m.malloy");
const OTHER = testFileURL("/n.malloy");
const FILES: Record<string, string> = {
   [MODEL]: `##! experimental { composite_sources sql_functions givens }
given: G :: number is sql_number("33")
import { people is persons } from "${OTHER}"
source: ones is duckdb.sql("SELECT 1 AS id")
source: marked is ones extend { dimension: mark is sql_number("11") }
source: things is duckdb.table('things') extend {
  join_one: o is marked on id = o.id
}
source: either is compose(ones, things)
query: tagged is things -> { select: tag is sql_number("22") }
source: from_query is tagged extend { dimension: t is tag }`,
   [OTHER]: `source: hidden is duckdb.sql("SELECT 5 AS id")
source: persons is hidden extend { dimension: p is id }`,
};
const ONES = "SELECT 1 AS id";
const HIDDEN = "SELECT 5 AS id";
const MARK = "SELECT 11";
const TAG = "SELECT 22";
const GIVEN = "SELECT 33";
const THINGS = "SELECT * FROM things";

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

async function compile(
   malloy: string,
): Promise<Parameters<typeof sqlReached>[0]> {
   const prepared = (await model.loadQuery(malloy).getPreparedQuery()) as {
      _query: unknown;
      _modelDef: { contents: Record<string, unknown>; givens?: unknown };
   };
   const { contents, givens } = prepared._modelDef;
   return { query: prepared._query, contents, givens };
}

describe("sqlReached", () => {
   const cases: [string, string[]][] = [
      ["run: ones -> { select: id }", [ONES]],
      ["run: marked -> { select: id }", [ONES, MARK]],
      ["run: things -> { select: id }", [ONES, MARK, THINGS]],
      ["run: either -> { select: id }", [ONES, MARK, THINGS]],
      ["run: people -> { select: p }", [HIDDEN]],
      ["run: people extend { dimension: z is 1 } -> { select: z }", [HIDDEN]],
      [
         "source: s is ones extend { dimension: y is id }\nrun: s -> { select: y }",
         [ONES],
      ],
      [
         "run: ones extend { join_one: w is people on id = w.id } -> { select: w.id }",
         [ONES, HIDDEN],
      ],
      // The query's own text, however the caller goes on from it.
      ["run: tagged", [ONES, MARK, TAG, THINGS]],
      ["run: tagged -> { select: tag }", [ONES, MARK, TAG, THINGS]],
      ["run: from_query -> { select: t }", [ONES, MARK, TAG, THINGS]],
   ];
   for (const [malloy, texts] of cases) {
      it(malloy, async () => {
         const reached = sqlReached(await compile(malloy));
         expect(
            [...new Set(reached.map(({ sql }) => sql.trim()))].sort(),
         ).toEqual([...texts, GIVEN].sort());
         expect(new Set(reached.map(({ connection }) => connection))).toEqual(
            new Set(["duckdb"]),
         );
      });
   }
});

type Compiled = Parameters<typeof sqlReached>[0];

describe("the list of a source, which its queries share", () => {
   const all = new ReachedSqlLists();
   const lists = { of: (compiled: Compiled) => all.of(compiled, () => true) };
   const textsOf = (compiled: Compiled) =>
      [...new Set(lists.of(compiled).map(({ sql }) => sql.trim()))].sort();

   it("is made once for the queries that add no text", async () => {
      const first = lists.of(await compile("run: marked -> { select: id }"));
      for (const query of [
         "run: marked -> { group_by: mark; where: id > 1 }",
         "run: marked -> { index: id }",
         "run: marked -> { group_by: x is round(id, 1); nest: n is { group_by: id } }",
      ]) {
         expect(lists.of(await compile(query))).toBe(first);
      }
   });

   it("holds no query's own text, and no other query goes without its own", async () => {
      const plain = "run: marked -> { select: id }";
      const before = textsOf(await compile(plain));
      for (const [query, own] of [
         ['run: marked -> { select: x is sql_number("44") }', "SELECT 44"],
         [
            'run: marked -> { select: id; where: sql_number("45") > 1 }',
            "SELECT 45",
         ],
         [
            "run: marked extend { join_one: w is people on id = w.id } -> { select: w.id }",
            HIDDEN,
         ],
      ]) {
         expect(textsOf(await compile(query))).toEqual([...before, own].sort());
         expect(textsOf(await compile(plain))).toEqual(before);
      }
   });

   it("is kept of no source that a query declares itself", async () => {
      const [own, plain] = await Promise.all(
         [
            "source: q1 is marked\nrun: q1 -> { select: id }",
            "run: marked -> { select: id }",
         ].map(compile),
      );
      const { q1, marked } = own.contents as Record<string, { fields: object }>;
      expect(q1.fields).toBe(marked.fields);
      const declares = (name: string) => name in plain.contents!;
      const first = all.of(own, declares);
      expect(all.of(own, declares)).not.toBe(first);
      expect(all.of(own, declares)).toEqual(first);
      expect(all.of(plain, declares)).toBe(all.of(plain, declares));
   });

   it("is made again for a model that is compiled again, and for a changed definition", async () => {
      const compiled = await compile("run: marked -> { select: id }");
      const first = lists.of(compiled);
      const again = structuredClone(compiled);
      expect(lists.of(again)).not.toBe(first);
      expect(lists.of(again)).toEqual(first);
      const { contents = {}, givens } = again;
      const ones = {
         ...(contents.ones as object),
         selectStr: "SELECT 6 AS id",
      };
      const marked = contents.marked as { fields: object[] };
      const mark = { ...marked, fields: [...marked.fields, ones] };
      expect(
         textsOf({ ...again, contents: { ...contents, marked: mark } }),
      ).toContain("SELECT 6 AS id");
      expect(textsOf({ ...again, givens: {} })).not.toContain(GIVEN);
      expect(textsOf({ ...again, givens })).toContain(GIVEN);
   });

   it("is of one source, not of another with the same fields", async () => {
      const { contents = {}, ...rest } = await compile(
         "run: ones -> { select: id }",
      );
      const text = {
         node: "genericSQLExpr",
         kids: { args: [] },
         src: ["SELECT_OF_OTHER"],
      };
      const other = { ...(contents.ones as object), filterList: [{ e: text }] };
      const query = { ...(rest.query as object), structRef: "other" };
      const both = { ...contents, other };
      const before = textsOf({ ...rest, contents: both });
      expect(textsOf({ ...rest, query, contents: both })).toEqual(
         [...before, "SELECT SELECT_OF_OTHER"].sort(),
      );
      expect(textsOf({ ...rest, contents: both })).toEqual(before);
   });

   it("is made again when a source that it names by name is another", () => {
      const table = (tablePath: string) => ({
         type: "table",
         name: tablePath,
         tablePath,
         dialect: "duckdb",
         connection: "duckdb",
         fields: [],
      });
      const outer = {
         type: "query_source",
         dialect: "duckdb",
         connection: "duckdb",
         fields: [],
         query: { type: "query", structRef: "inner", pipeline: [] },
      };
      const query = { type: "query", structRef: "outer", pipeline: [] };
      const readsOver = (tablePath: string) =>
         textsOf({
            query,
            contents: { outer, inner: table(tablePath) },
            givens: undefined,
         });
      expect(readsOver("a")).toEqual(["SELECT * FROM a"]);
      expect(readsOver("b")).toEqual(["SELECT * FROM b"]);
   });
});

it("reads a chain of query sources to its end, however long", async () => {
   const chain = Array.from(
      { length: 150 },
      (_, i) => `source: c${i + 1} is c${i} -> { select: id }`,
   );
   const compiled = await compile(
      ["source: c0 is ones", ...chain, "run: c150 -> { select: id }"].join(
         "\n",
      ),
   );
   expect(relationsReached(compiled.query, compiled.contents).size).toBe(1);
   expect(sqlReached(compiled).map(({ sql }) => sql)).toContain(ONES);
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
      ).toMatchObject({
         inputs: [],
         outside: [{ connectionName: "duckdb", handle: "late" }],
      });
   });
});
