// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   Malloy,
   type Connection,
   type SQLSourceDef,
   type SQLSourceRequest,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { sqlTextsOf } from "./sql_texts";

const url = new URL(testFileURL("texts.malloy"));
const fields = ["id", "q", "z"].map((name) => ({
   type: "number",
   numberType: "integer",
   name,
})) as SQLSourceDef["fields"];

/** The texts that the compile of `text` asks the schema of. */
async function askedBy(text: string): Promise<Set<string>> {
   const asked = new Set<string>();
   const connection = (name: string) =>
      ({
         name,
         dialectName: "duckdb",
         getDigest: () => name,
         fetchSchemaForSQLStruct: async (request: SQLSourceRequest) => {
            asked.add(JSON.stringify([request.connection, request.selectStr]));
            const structDef = {
               ...request,
               type: "sql_select",
               name: `text ${asked.size}`,
               dialect: "duckdb",
               fields,
            };
            return { structDef };
         },
      }) as unknown as Connection;
   await Malloy.compile({
      url,
      urlReader: { readURL: async () => text },
      connections: { lookupConnection: async (name) => connection(name!) },
   });
   return asked;
}

/** One way to write an SQL text each. */
const WAYS: [string, string][] = [
   ["three quotes", 'duckdb.sql("""select 1 as id""")'],
   ["lines", 'duckdb.sql("""\n      select 1 as id,\n\t  2 as q\n   """)'],
   ["Windows lines", 'duckdb.sql("""select 1\r\n as id\r\n""")'],
   ["double quotes", 'duckdb.sql("select 1 as id")'],
   ["single quotes", "duckdb.sql('select 1 as id')"],
   ["escapes", 'duckdb.sql("select \\"a\\" as id, \'x\\\\y\' \\u0041 \\n z")'],
   ["escaped single quotes", "duckdb.sql('select \\'a\\' as id')"],
   ["escapes in three quotes", 'duckdb.sql("""\'a\\nb\\\\\' "q" \\""" x""")'],
   ["a last quote", 'duckdb.sql("""select "a" """)'],
   ["percents", "duckdb.sql(\"\"\"select 5 % 2, '%', '%%{', '% {', '}'\"\"\")"],
   ["dollars", 'duckdb.sql("""select $1 as id, $$x$$ as q""")'],
   ["more than ASCII", 'duckdb.sql("""select \'é😀\u2028\' as id""")'],
   ["nothing", 'duckdb.sql("""""")'],
   ["nothing, in short", 'duckdb.sql("")'],
   [
      "comments",
      'duckdb.sql(\n -- one\n """select 1 -- two\n /* x */ as id""" // three\n)',
   ],
   ["a quoted connection", '`duckdb`.sql("""select 1 as id""")'],
   ["a query", 'duckdb.sql("""select * from %{ s -> { select: * } }""")'],
   ["a source", 'duckdb.sql("""select * from %{ s } w""")'],
   [
      "a text in a query",
      'duckdb.sql("""from %{ duckdb.sql("""select 7 as z""") -> { select: * } }""")',
   ],
];
const PLACES: [string, (sql: string) => string][] = [
   [
      "a source",
      (sql) => `source: x is ${sql} extend { measure: n is count() }`,
   ],
   ["a query", (sql) => `query: x is ${sql} -> { select: * }`],
   ["a run", (sql) => `run: ${sql} -> { select: * }`],
   ["a join", (sql) => `source: x is s extend { join_cross: j is ${sql} }`],
   [
      "a composite",
      (sql) =>
         `##! experimental.composite_sources\nsource: x is compose(${sql}, s)`,
   ],
];

describe("the SQL texts that a parse tells", () => {
   for (const [place, textOf] of PLACES) {
      it.each(WAYS)(
         `are what the compile asks for: %s, in ${place}`,
         async (_way, sql) => {
            const inside = sql.includes("%{ ");
            const flags = textOf(sql).startsWith("##!");
            const s = 'source: s is duckdb.sql("""select 0 as q""")';
            const [first, ...rest] = textOf(sql).split("\n");
            const text = flags
               ? [first, s, ...rest].join("\n")
               : [s, first, ...rest].join("\n");
            const told = sqlTextsOf(Malloy.parse({ url, source: text }));
            const whole = told.whole.map((one) =>
               JSON.stringify([one.connection, one.sql]),
            );
            const asked = await askedBy(text);
            expect(told.others).toBe(inside);
            for (const one of whole) expect(asked).toContain(one);
            expect(asked.size - new Set(whole).size).toBe(inside ? 1 : 0);
         },
      );
   }

   it("are of the connection that is named", () => {
      const source = 'source: x is `other db`.sql("select 1 as id")';
      expect(sqlTextsOf(Malloy.parse({ url, source }))).toEqual({
         whole: [{ connection: "other db", sql: "select 1 as id" }],
         others: false,
      });
   });

   it("are none in a text that does not parse, or that has none", () => {
      for (const source of [
         "source: x is",
         'source: x is wh.sql("""select 1',
         "source: x is wh.table('t')",
      ]) {
         expect(sqlTextsOf(Malloy.parse({ url, source })).whole).toEqual([]);
      }
   });
});
