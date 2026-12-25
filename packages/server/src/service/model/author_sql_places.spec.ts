// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every place a model can hold a raw SQL expression is in its author SQL
 * inventory (author_sql_inventory.ts), under the connection the text runs on.
 * Each place is read on a DuckDB source, on a managed DuckLake one, and on a
 * Postgres one, whose SQL DuckDB's parser is never asked about.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type Connection,
   type ModelDef,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { loadTempPackage } from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   authorSqlRefusals,
   type AuthorSqlWarning,
} from "../duckdb/duckdb_lockdown";
import { DUCKDB_STATEMENT_SEPARATOR } from "../duckdb/single_select";
import { authorSqlInventory } from "./author_sql_inventory";

const FLAGS =
   "##! experimental { sql_functions parameters composite_sources givens }\n";

/** Each place, for a source `s` on `table`, holding the expression `x`. */
const PLACES: Record<string, (x: string, table: string) => string> = {
   "a dimension": (x) => `source: a is s extend { dimension: g is ${x} }`,
   "a view": (x) =>
      `source: a is s extend { view: v is { group_by: g is ${x} } }`,
   "a query": (x) => `query: q is s -> { group_by: g is ${x} }`,
   "an unnamed query": (x) => `run: s -> { group_by: g is ${x} }`,
   "a query on a table": (x, table) =>
      `query: q is ${table} -> { group_by: g is ${x} }`,
   "a query's select": (x) => `query: q is s -> { select: g is ${x} }`,
   "a query's aggregate": (x) =>
      `query: q is s -> { aggregate: g is max(${x}) }`,
   "a query's calculation": (x) =>
      `query: q is s -> { group_by: n; calculate: g is lag(n) + ${x} }`,
   "a query's where": (x) =>
      `query: q is s -> { group_by: n; where: ${x} = 1 }`,
   "a query's having": (x) =>
      `query: q is s -> { group_by: n; aggregate: k is count(); having: count() > ${x} }`,
   "a query's extend": (x) =>
      `query: q is s -> { extend: { dimension: g is ${x} } group_by: g }`,
   "a query's join condition": (x) =>
      `query: q is s -> { extend: { join_one: j is s on j.n = ${x} } group_by: j.n }`,
   "a nest": (x) => `query: q is s -> { nest: z is { group_by: g is ${x} } }`,
   "a later stage": (x) =>
      `query: q is s -> { group_by: n } -> { group_by: g is ${x} }`,
   "a refinement of a query": (x) =>
      `query: a is s -> { group_by: n }\nquery: q is a + { group_by: g is ${x} }`,
   "a refinement of a view": (x) =>
      `source: a is s extend { view: v is { group_by: n } }\nquery: q is a -> v + { group_by: g is ${x} }`,
   "a query on a query": (x) =>
      `query: a is s -> { group_by: n }\nquery: q is a -> { group_by: g is ${x} }`,
   "a source's own query": (x) => `source: q is s -> { group_by: g is ${x} }`,
   "a query a source reads": (x) =>
      `query: a is s -> { group_by: g is ${x} }\nsource: q is a extend { }`,
   "a query on a composite source": (x) =>
      `source: k is compose(s, s extend { dimension: g is n })\nquery: q is k -> { group_by: h is ${x}, g }`,
   "a parameter's default": (x, table) =>
      `source: b(p::number is ${x}) is ${table} extend { dimension: z is p }`,
   "an argument of a query's source": (x, table) =>
      `source: b(p::number) is ${table} extend { dimension: z is p }\nquery: q is b(p is ${x}) -> { group_by: z }`,
   "a source extending a query": (x) =>
      `query: a is s -> { group_by: g is ${x} }\nsource: q is a extend { dimension: h is 1 }`,
   "a source refining a query": (x) =>
      `query: a is s -> { group_by: g is ${x} }\nsource: q is a + { limit: 1 }`,
   "a query a source joins": (x) =>
      `query: a is s -> { group_by: g is ${x} }\nsource: q is s extend { join_cross: j is a }`,
   "a given's default": (x) => `given: G::number is ${x}`,
   "the first of 300 terms": (x) =>
      `query: q is s -> { group_by: g is ${x}${" + n".repeat(300)} }`,
};

const NAMES = Object.keys(PLACES);
const workingDirectory = fs.mkdtempSync(path.join(os.tmpdir(), "sql-places-"));
let duckdb: DuckDBConnection;
let credible: DuckDBConnection;
let connections: Map<string, Connection>;

/** A Postgres connection that answers a schema and runs nothing. */
const postgres = {
   name: "pg",
   dialectName: "postgres",
   getDigest: () => "pg",
   isPool: () => false,
   canPersist: () => false,
   canStream: () => false,
   fetchSchemaForTables: async (tables: Record<string, string>) => ({
      schemas: Object.fromEntries(
         Object.entries(tables).map(([key, tablePath]) => [
            key,
            {
               type: "table",
               name: key,
               tablePath,
               dialect: "postgres",
               connection: "pg",
               fields: [{ name: "n", type: "number", numberType: "integer" }],
            },
         ]),
      ),
      errors: {},
   }),
} as unknown as Connection;

beforeAll(async () => {
   const session = (name: string) =>
      new DuckDBConnection({
         name,
         databasePath: ":memory:",
         workingDirectory,
      });
   duckdb = session("duckdb");
   credible = session("credible");
   await duckdb.runSQL("CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS n");
   await credible.runSQL("CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS n");
   connections = new Map<string, Connection>([
      ["duckdb", duckdb],
      ["credible", credible],
      ["pg", postgres],
   ]);
});

afterAll(async () => {
   await duckdb?.close();
   await credible?.close();
   fs.rmSync(workingDirectory, { recursive: true, force: true });
});

async function compiled(
   text: string,
   files: Record<string, string> = {},
): Promise<ModelDef> {
   const runtime = new Runtime({
      urlReader: {
         readURL: async (url: URL) =>
            files[path.posix.basename(url.pathname)] ?? text,
      },
      connections: new FixedConnectionMap(connections, "duckdb"),
   });
   return (await runtime.loadModel(new URL(testFileURL("m.malloy"))).getModel())
      ._modelDef;
}

const model = (name: string, table: string, x: string) =>
   `${FLAGS}source: s is ${table}\n${PLACES[name](x, table)}`;

const refusals = (def: ModelDef) =>
   authorSqlRefusals("m.malloy", authorSqlInventory(def), {
      managedSchemas: async (connection) =>
         connection === "credible" ? new Set(["main"]) : undefined,
   });

describe("a raw SQL expression in each place of a model", () => {
   it.each(NAMES)("%s: on DuckDB, is listed", async (name) => {
      const table = "duckdb.table('t')";
      const bad = await compiled(
         model(name, table, 'sql_number("1); SELECT (1")'),
      );
      expect((await refusals(bad)).join()).toContain("must read as one SELECT");
      expect(
         await refusals(await compiled(model(name, table, 'sql_number("1")'))),
      ).toEqual([]);
   });

   it.each(NAMES)(
      "%s: on managed DuckLake, is listed with its connection",
      async (name) => {
         const table = "credible.table('t')";
         const read = (schema: string) =>
            `sql_number("(SELECT max(n) FROM ${schema}.t)")`;
         const outside = await refusals(
            await compiled(model(name, table, read("elsewhere"))),
         );
         expect(outside).toHaveLength(1);
         expect(outside[0]).toContain("elsewhere");
         expect(
            await refusals(await compiled(model(name, table, read("main")))),
         ).toEqual([]);
      },
   );

   it.each(NAMES)("%s: on Postgres, is not DuckDB's to judge", async (name) => {
      const def = await compiled(
         model(
            name,
            "pg.table('public.t')",
            "sql_number(\"n #>> '{a}' ? 'b'\")",
         ),
      );
      expect(authorSqlInventory(def)).toEqual({
         sqlSources: [],
         tablePaths: [],
         expressions: [],
         byConnection: [],
      });
      expect(await refusals(def)).toEqual([]);
   });
});

describe("text whose source is not beside it", () => {
   const x = 'sql_number("7")';
   const on = (def: ModelDef) =>
      authorSqlInventory(def)
         .byConnection.filter(({ sql }) => sql === "SELECT 7")
         .map(({ connection }) => connection)
         .sort();

   it("lists a given's default for each DuckDB connection the model reads", async () => {
      const given = `given: G::number is ${x}\n`;
      const sources = ["duckdb", "credible", "pg"].map(
         (name) => `source: ${name}_s is ${name}.table('t')\n`,
      );
      expect(on(await compiled(FLAGS + given + sources.join("")))).toEqual([
         "credible",
         "duckdb",
      ]);
      expect(on(await compiled(FLAGS + given + sources[2]))).toEqual([]);
      // Alone in a file it runs nowhere; the file that imports it lists it.
      const alone = await compiled(FLAGS + given);
      expect(authorSqlInventory(alone).expressions).toEqual([]);
      expect(
         on(
            await compiled(`${FLAGS}import "g.malloy"\n${sources[1]}`, {
               "g.malloy": FLAGS + given,
            }),
         ),
      ).toEqual(["credible"]);
   });

   it.each([
      ["with its source", "import { s, q }"],
      ["without its source", "import { q }"],
      ["under another name", "import { p is q }"],
   ])(
      "lists an imported query %s on its own connection",
      async (_how, from) => {
         for (const [name, listed] of [
            ["credible", ["credible"]],
            ["pg", []],
         ] as const) {
            const def = await compiled(
               `${from} from "q.malloy"\nsource: k is duckdb.table('t')`,
               {
                  "q.malloy": `${FLAGS}source: s is ${name}.table('t')\nquery: q is s -> { group_by: g is ${x} }`,
               },
            );
            expect([name, on(def)]).toEqual([name, [...listed]]);
         }
      },
   );

   it("lists a query on a source imported under another name", async () => {
      const def = await compiled(
         `${FLAGS}import { z is s } from "s.malloy"\nquery: q is z -> { group_by: g is ${x} }`,
         { "s.malloy": "source: s is credible.table('t')" },
      );
      expect(on(def)).toEqual(["credible"]);
   });

   it("reads a call of a function Malloy does not know, in a query too", async () => {
      const def = await compiled(
         `${FLAGS}source: s is duckdb.table('t')\nquery: q is s -> { group_by: g is current_setting!string('threads') }`,
      );
      expect((await refusals(def)).join()).toContain("current_setting");
   });
});

describe("a minus directly before an argument", () => {
   const MINUS = 'sql_number("${n}-${n}")';
   const CODE = "raw-sql-minus-before-argument";
   const DUCKDB = "duckdb.table('t')";
   const IN_A_SOURCE = ["a dimension", "a view", "a source's own query"];
   const IN_A_QUERY = NAMES.filter((name) =>
      /^(a query|an unnamed query|a nest|a later stage|a refinement|a source (extending|refining)|the first)/.test(
         name,
      ),
   ).filter((name) => name !== "a query's join condition");

   async function judged(text: string) {
      const warned: AuthorSqlWarning[] = [];
      const refused = await authorSqlRefusals(
         "m.malloy",
         authorSqlInventory(await compiled(text)),
         {
            managedSchemas: async (name) =>
               name === "credible" ? new Set(["main"]) : undefined,
            warn: (warning) => warned.push(warning),
         },
      );
      return { refused: refused.length, warned: warned.map((w) => w.code) };
   }

   it.each(IN_A_QUERY)(
      "%s: warns, or refuses on a managed connection",
      async (name) => {
         expect(await judged(model(name, DUCKDB, MINUS))).toEqual({
            refused: 0,
            warned: [CODE],
         });
         expect(
            await judged(model(name, "credible.table('t')", MINUS)),
         ).toEqual({ refused: 1, warned: [] });
         // The minus alone: nothing else is let through with it.
         for (const more of [
            "; SELECT 1",
            ` ${DUCKDB_STATEMENT_SEPARATOR}\n + 1`,
            " + (SELECT count(*) FROM duckdb_settings())",
         ]) {
            const text = `sql_number("""\${n}-\${n}${more}""")`;
            expect([more, await judged(model(name, DUCKDB, text))]).toEqual([
               more,
               { refused: 1, warned: [] },
            ]);
         }
      },
   );

   it("shows every argument in the warning, one at the end too", async () => {
      const warned: string[] = [];
      await authorSqlRefusals(
         "m.malloy",
         authorSqlInventory(await compiled(model("a query", DUCKDB, MINUS))),
         { warn: ({ message }) => warned.push(message) },
      );
      expect(warned.join()).toContain("argument: ? - ?.");
   });

   it.each(IN_A_SOURCE)("%s: refuses", async (name) => {
      expect(await judged(model(name, DUCKDB, MINUS))).toEqual({
         refused: 1,
         warned: [],
      });
   });

   it("reads as itself with a space, with an argument last in the text", async () => {
      const text = 'sql_number("${n} - ${n}")';
      for (const name of ["a dimension", "a query"]) {
         for (const table of [DUCKDB, "credible.table('t')"]) {
            expect([
               name,
               table,
               await judged(model(name, table, text)),
            ]).toEqual([name, table, { refused: 0, warned: [] }]);
         }
      }
   });

   it("refuses in a view, though a query runs the view", async () => {
      const text = `${model("a view", DUCKDB, MINUS)}\nquery: q is a -> v`;
      expect(await judged(text)).toEqual({ refused: 1, warned: [] });
   });

   it("never reads as a comment: Malloy writes a negative argument in brackets", async () => {
      const text = (argument: string) => `${FLAGS}given: G::number is -1
source: s(p::number) is duckdb.table('t') extend {
  dimension: literal is -1, given_g is $G, param is p, raw is sql_number("-1"), negated is -n
}
query: q is s(p is ${argument === "param" ? "-1" : "$G"}) -> { group_by: g is sql_number("\${n}-\${${argument}}") }`;
      const runtime = new Runtime({
         urlReader: { readURL: async () => "" },
         connections: new FixedConnectionMap(connections, "duckdb"),
      });
      for (const name of ["literal", "given_g", "param", "raw", "negated"]) {
         const q = runtime.loadModel(text(name)).loadQueryByName("q");
         expect([name, await q.getSQL()]).toEqual([
            name,
            expect.stringContaining('base."n"-('),
         ]);
         expect((await q.run()).data.toObject()).toEqual([{ g: 2 }]);
      }
   });

   it("is a package warning naming the file, the line and the fix", async () => {
      const source = `${FLAGS}source: s is duckdb.sql("SELECT 5 AS n, 2 AS m")\n`;
      const query =
         'query: q is s -> { group_by: g is sql_number("${n}-${m}") }';
      const { pkg, cleanup } = await loadTempPackage({
         "a.malloy": source + query,
         "b.malloy": 'import "a.malloy"',
         "n.malloynb": `>>>markdown\n# N\n>>>malloy\n${source}>>>malloy\n${query}`,
      });
      try {
         const warnings = pkg
            .getPackageMetadata()
            .warnings?.filter((w) => w.code === CODE);
         expect(warnings?.map((w) => [w.model, w.severity])).toEqual([
            ["a.malloy", "warn"],
            ["n.malloynb", "warn"],
         ]);
         expect(warnings?.[0].message).toStartWith("a.malloy, line 3: ");
         expect(warnings?.[0].message).toContain("put a space after the minus");
         expect(warnings?.[1].message).toStartWith("n.malloynb, line 7: ");
      } finally {
         await cleanup();
      }
   });
});

describe("text that is not one expression", () => {
   const TABLE = "source: k is duckdb.table('t')\n";

   it("may end in a comment only when a line break closes it", async () => {
      const text = (sql: string) =>
         `${FLAGS}${TABLE}source: d is k extend { dimension: g is sql_number("""${sql}""") }\nquery: q is k -> { group_by: g is sql_number("""${sql}""") }`;
      for (const sql of ["1 -- x", "1\n-- x", "${n}-${n} -- x"]) {
         expect([
            sql,
            (await refusals(await compiled(text(sql)))).length,
         ]).toEqual([sql, 2]);
      }
      for (const sql of ["1 -- x\n", "1 /* x */", "1 -- x\n + 1"]) {
         expect([sql, await refusals(await compiled(text(sql)))]).toEqual([
            sql,
            [],
         ]);
      }
   });

   it("names the given, and the file to move it to", async () => {
      // Another database's SQL, and a name no DuckDB connection exposes.
      for (const sql of ["1 #>> 2 ? 3", "current_setting('x')"]) {
         const text = `${FLAGS}given: G::number is sql_number("${sql}")\nsource: p is pg.table('t') extend { dimension: g is $G }\n`;
         const [refusal, ...more] = await refusals(
            await compiled(text + TABLE),
         );
         expect(more).toEqual([]);
         expect(refusal).toContain("the default of given 'G'");
         expect(refusal).toContain(
            "move the given to a file that reads no DuckDB source",
         );
         expect(await refusals(await compiled(text))).toEqual([]);
      }
      const other = `${FLAGS}${TABLE}query: q is k -> { group_by: g is sql_number("1 #>> 2 ? 3") }`;
      expect((await refusals(await compiled(other))).join()).not.toContain(
         "given",
      );
   });

   it("does not load in a query or a given's default", async () => {
      for (const text of [
         `${FLAGS}${TABLE}query: q is k -> { group_by: g is sql_number("1 as g) INSERT INTO other WITH s2 AS (SELECT 1") } -> { select: g }`,
         `${FLAGS}given: G::number is sql_number("1) as g) INSERT INTO other WITH s2 AS (SELECT (1")\n${TABLE}query: q is k -> { group_by: g is $G } -> { select: g }`,
         // Not read on DuckDB, beside a DuckDB source a caller could read it on.
         `${FLAGS}given: G::number is sql_number("1) as g) INSERT INTO other WITH s2 AS (SELECT (1")\n${TABLE}source: p is pg.table('t') extend { dimension: g is $G }`,
      ]) {
         expect((await refusals(await compiled(text))).join()).toContain(
            "must read as one SELECT",
         );
      }
   });
});

describe("a notebook", () => {
   const bad = 'run: s -> { group_by: g is sql_number("1); SELECT (1") }';
   const fine = "run: s -> { group_by: n }";

   it.each([
      ["an earlier cell's", [bad, fine]],
      ["the first of a cell's two", [`${bad}\n${fine}`]],
      ["the last cell's", [fine, bad]],
   ])("lists %s query", async (_which, queries) => {
      const cells = [
         `${FLAGS}source: s is duckdb.sql("SELECT 1 AS n")`,
         ...queries,
      ];
      const load = loadTempPackage({
         "n.malloynb": cells.map((cell) => `>>>malloy\n${cell}`).join("\n"),
      });
      const error = await load.then(
         () => undefined,
         (e: unknown) => e as Error,
      );
      expect(error?.message).toContain("must read as one SELECT");
   });
});
