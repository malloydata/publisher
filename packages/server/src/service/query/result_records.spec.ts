// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A record whose row omits a key its type declares, as a Snowflake OBJECT
// does (Malloy infers its keys by sampling; OBJECT_CONSTRUCT drops NULL
// keys). DuckDB's structs always carry every key, so each test runs a real
// query and then removes keys from the rows, as a Snowflake row arrives.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime, type Result } from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { internalErrorToHttpError, ResultShapeError } from "../../errors";
import {
   loadAuthorizeModel,
   type LoadedAuthorizeModel,
   queryRows,
} from "../../test_helpers/authorize_fixture";
import { mapRunError, serializeWithinCaps } from "./query_execution";

const MODEL = `
source: t is duckdb.sql("""
  select
    {'n': 1, 's': 'a', 'inner': {'x': 2, 'y': 3}} as obj,
    [{'k': 4, 'm': 5}] as arr,
    [[{'k': 6, 'm': 7}]] as nested_arr
""")
`;

const connection = new DuckDBConnection("duckdb", ":memory:");
const model = new SingleConnectionRuntime({ connection } as never).loadModel(
   MODEL,
);
afterAll(() => connection.close());

const CAPS = {
   sql: "SELECT 1",
   maxRows: 100,
   maxBytes: 1_000_000,
   source: "model_query" as const,
};

async function run(): Promise<{
   result: Result;
   row: Record<string, unknown>;
}> {
   const result = await model.loadQuery("run: t -> { select: * }").run();
   return {
      result,
      row: result.data.rawData[0] as unknown as Record<string, unknown>,
   };
}

describe("a record whose row omits a declared key", () => {
   it("reads the key as null, at the top level and nested", async () => {
      const { result, row } = await run();
      const obj = row.obj as Record<string, unknown>;
      delete obj.n;
      delete (obj.inner as Record<string, unknown>).y;
      const { wrapped } = serializeWithinCaps(result, CAPS);
      const rows = wrapped.data as Malloy.CellWithArrayCell;
      const objIndex = wrapped.schema.fields.findIndex((f) => f.name === "obj");
      const objCell = (rows.array_value[0] as Malloy.CellWithRecordCell)
         .record_value[objIndex] as Malloy.CellWithRecordCell;
      expect(objCell.record_value[0]).toEqual({ kind: "null_cell" });
      expect(
         (objCell.record_value[2] as Malloy.CellWithRecordCell).record_value[1],
      ).toEqual({ kind: "null_cell" });
      expect(obj).toEqual({ n: null, s: "a", inner: { x: 2, y: null } });
   });

   it("reads the key as null in a record inside an array, and an array of arrays", async () => {
      const { result, row } = await run();
      delete (row.arr as Record<string, unknown>[])[0].m;
      delete (row.nested_arr as Record<string, unknown>[][])[0][0].k;
      serializeWithinCaps(result, CAPS);
      expect(row.arr).toEqual([{ k: 4, m: null }]);
      expect(row.nested_arr).toEqual([[{ k: null, m: 7 }]]);
   });

   it("answers with no SQL where it cannot be shown", async () => {
      const { result } = await run();
      const { serialized } = serializeWithinCaps(result, {
         ...CAPS,
         sql: undefined,
      });
      expect(JSON.parse(serialized)).not.toHaveProperty("sql");
      expect(JSON.parse(serialized)).toHaveProperty("data");
   });

   it("carries the key into a compact answer too", async () => {
      const { result, row } = await run();
      delete (row.obj as Record<string, unknown>).s;
      const { serialized } = serializeWithinCaps(result, {
         ...CAPS,
         compact: true,
      });
      expect(JSON.parse(serialized)[0].obj).toEqual({
         n: 1,
         s: null,
         inner: { x: 2, y: 3 },
      });
   });
});

describe("a row the result cannot hold", () => {
   it("is a 502 with a server-authored message, through mapRunError", async () => {
      const { result, row } = await run();
      // A string field holding a number: Malloy's wrapper throws on it.
      (row.obj as Record<string, unknown>).s = 5;
      let thrown: unknown;
      try {
         serializeWithinCaps(result, CAPS);
      } catch (err) {
         thrown = err;
      }
      expect(thrown).toBeInstanceOf(ResultShapeError);
      let mapped: unknown;
      try {
         mapRunError(thrown, {
            packageName: "p",
            modelPath: "m.malloy",
            failurePrefix: "Query execution failed",
            passThrough: [],
            logFailure: () => {},
         });
      } catch (err) {
         mapped = err;
      }
      expect(mapped).toBe(thrown);
      const answer = internalErrorToHttpError(mapped as Error, { log: false });
      expect(answer.status).toBe(502);
      expect(answer.json.message).not.toContain("Invalid string");
      expect(answer.json.message).toContain("does not fit the result's schema");
   });
});

describe("a record column whose row holds no record", () => {
   it("answers a scalar where a record with a timestamp key is declared as null", async () => {
      const result = await model
         .loadQuery(
            `run: duckdb.sql("""select {'ts': TIMESTAMP '2024-01-01 00:00:00', 'n': 1} as rec""") -> { select: rec }`,
         )
         .run();
      (result.data.rawData[0] as unknown as Record<string, unknown>).rec = 5;
      const { serialized } = serializeWithinCaps(result, {
         ...CAPS,
         compact: true,
      });
      expect(JSON.parse(serialized)[0].rec).toBeNull();
   });

   it("is a 502 when Malloy's row mapping throws a TypeError on a value, whatever the engine's wording", async () => {
      const result = await model
         .loadQuery(
            `run: duckdb.sql("""select {'ts': TIMESTAMP '2024-01-01 00:00:00', 'n': 1} as rec""") -> { select: rec }`,
         )
         .run();
      // A key present with no value: Malloy's date conversion reads
      // `value.value` and throws a TypeError, worded per engine.
      (result.data.rawData[0] as unknown as Record<string, unknown>).rec = {
         ts: undefined,
         n: 1,
      };
      expect(() => serializeWithinCaps(result, CAPS)).toThrow(ResultShapeError);
   });
});

describe("text in a column of numbers", () => {
   const NUMBERS = `run: duckdb.sql("""
      select 1::BIGINT as big, 2::INTEGER as n, 1.5::DOUBLE as f,
         {'n': 3::BIGINT} as rec, [4::BIGINT] as list,
         [{'n': 5::INTEGER}] as recs, 'g' as s
   """)`;
   const loadNumbers = async (stages: string) => {
      const result = await model.loadQuery(`${NUMBERS} -> ${stages}`).run();
      return {
         result,
         rows: result.data.rawData as unknown as Record<string, unknown>[],
      };
   };
   const answers = (result: Result, compact: boolean) =>
      JSON.parse(serializeWithinCaps(result, { ...CAPS, compact }).serialized);

   // As the drivers hand them over, which hold a number as text to keep its digits.
   for (const [driver, text, number] of [
      ["Postgres int8", "9007199254740993", 9007199254740992],
      ["Postgres numeric", "-12.340", -12.34],
      ["Postgres", "NaN", NaN],
      ["Postgres", "-Infinity", -Infinity],
      [
         "Snowflake NUMBER(38,0)",
         "12345678901234567890123",
         1.2345678901234568e22,
      ],
      ["Snowflake", "1.5e-7", 1.5e-7],
      ["Snowflake", "inf", NaN],
      ["Trino decimal", "0.00", 0],
      ["Trino double", "Infinity", Infinity],
      ["MySQL DECIMAL", "18014398509481986", 18014398509481984],
      ["MySQL DECIMAL", "+7.10", 7.1],
      ["MySQL ZEROFILL", "00012", 12],
   ] as const) {
      it(`passes ${text}, from ${driver}`, async () => {
         const { result, rows } = await loadNumbers("{ select: big, f }");
         Object.assign(rows[0], { big: text, f: text });
         const { wrapped } = serializeWithinCaps(result, CAPS);
         const [big, f] = (
            (wrapped.data as Malloy.CellWithArrayCell)
               .array_value[0] as Malloy.CellWithRecordCell
         ).record_value as Malloy.CellWithNumberCell[];
         expect([big.number_value, f.number_value]).toEqual([number, number]);
         expect(big.string_value).toBe(text);
         expect(rows[0]).toEqual({ big: text, f: text });
      });
   }

   it("keeps null as null, and text in a column of text", async () => {
      const { result, rows } = await loadNumbers("{ select: big, n, f, s }");
      Object.assign(rows[0], { big: null, n: null, f: null, s: "" });
      expect(answers(result, true)).toEqual([
         { big: null, n: null, f: null, s: "" },
      ]);
   });

   const places: [string, string, (row: never, text: string) => void][] = [
      [
         "a big integer",
         "{ select: big }",
         (r: { big: string }, t) => (r.big = t),
      ],
      ["an integer", "{ select: n }", (r: { n: string }, t) => (r.n = t)],
      ["a float", "{ select: f }", (r: { f: string }, t) => (r.f = t)],
      [
         "a total",
         "{ aggregate: t is big.sum() }",
         (r: { t: string }, t) => (r.t = t),
      ],
      [
         "a record",
         "{ select: rec }",
         (r: { rec: { n: string } }, t) => (r.rec.n = t),
      ],
      [
         "a list",
         "{ select: list }",
         (r: { list: string[] }, t) => (r.list[0] = t),
      ],
      [
         "a list of records",
         "{ select: recs }",
         (r: { recs: { n: string }[] }, t) => (r.recs[0].n = t),
      ],
      [
         "a nested view's row",
         "{ group_by: s; nest: a is { group_by: n; nest: b is { group_by: big } } }",
         (r: { a: { b: { big: string }[] }[] }, t) => (r.a[0].b[0].big = t),
      ],
   ];
   for (const [place, stages, put] of places) {
      it(`is a 502 in ${place}, in full and compact`, async () => {
         for (const text of ["x0", "", "  ", "12 apples", "true"]) {
            for (const compact of [false, true]) {
               const { result, rows } = await loadNumbers(stages);
               put(rows[0] as never, text);
               expect(() => answers(result, compact)).toThrow(ResultShapeError);
            }
         }
      });
   }

   it("names the column in the log, and not the text", async () => {
      const { result, rows } = await loadNumbers("{ select: big }");
      rows[0].big = "ann@example.com";
      const logged = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         expect(() => answers(result, false)).toThrow(ResultShapeError);
         const [[, fields]] = logged.mock.calls as unknown as [
            [string, object],
         ];
         expect(JSON.stringify(fields)).toContain("big");
         expect(JSON.stringify(fields)).not.toContain("ann@");
      } finally {
         logged.mockRestore();
      }
   });
});

describe("a throw while the result is wrapped", () => {
   it("is a 502 for a value Malloy cannot convert: a timestamp no date parses", async () => {
      const result = await model
         .loadQuery("run: t -> { select: ts is now() }")
         .run();
      (result.data.rawData[0] as unknown as Record<string, unknown>).ts =
         "not a date";
      expect(() => serializeWithinCaps(result, CAPS)).toThrow(ResultShapeError);
   });

   it("is rethrown unchanged when Publisher's own code throws, not read as a database fault", async () => {
      const { result } = await run();
      // The drill-metadata correction throws on a field's metadata.
      const structs = result._queryResult.structs as unknown as {
         fields: object[];
      }[];
      Object.defineProperty(
         structs[structs.length - 1].fields[0],
         "resultMetadata",
         {
            get() {
               throw new TypeError("a bug in the drill-metadata correction");
            },
         },
      );
      let thrown: unknown;
      try {
         serializeWithinCaps(result, CAPS);
      } catch (err) {
         thrown = err;
      }
      expect(thrown).toBeInstanceOf(TypeError);
      expect(thrown).not.toBeInstanceOf(ResultShapeError);
   });
});

describe("a model query whose database row does not fit", () => {
   /** The model, with each row the database returns passed through `edit`. */
   async function withEditedRows<T>(
      edit: (row: Record<string, Record<string, unknown>>) => void,
      body: (loaded: LoadedAuthorizeModel) => Promise<T>,
   ): Promise<T> {
      const loaded = await loadAuthorizeModel(
         `source: t is duckdb.sql("""select {'n': 1, 's': 'a'} as obj""")`,
      );
      const runSQL = loaded.duckdb.runSQL.bind(loaded.duckdb);
      const spy = spyOn(loaded.duckdb, "runSQL").mockImplementation(
         async (...args: Parameters<typeof runSQL>) => {
            const data = await runSQL(...args);
            for (const row of data.rows) edit(row as never);
            return data;
         },
      );
      try {
         expect(loaded.error).toBeUndefined();
         return await body(loaded);
      } finally {
         spy.mockRestore();
         await loaded.cleanup();
      }
   }

   it("answers with the omitted key as null", async () => {
      const rows = await withEditedRows(
         (row) => delete row.obj.n,
         ({ model }) => queryRows(model, "run: t -> { select: obj }"),
      );
      expect(rows).toEqual([{ obj: { n: null, s: "a" } }]);
   });

   it("is a 502, not an unclassified 500, when a value has the wrong type", async () => {
      let thrown: unknown;
      await withEditedRows(
         (row) => {
            row.obj.s = 5;
         },
         async ({ model }) => {
            try {
               await queryRows(model, "run: t -> { select: obj }");
            } catch (err) {
               thrown = err;
            }
         },
      );
      expect(thrown).toBeInstanceOf(ResultShapeError);
      expect(
         internalErrorToHttpError(thrown as Error, { log: false }).status,
      ).toBe(502);
   });

   it("is a 502 once a number column holds text in the database, and answers while the text reads as numbers", async () => {
      const duckdb = new DuckDBConnection("duckdb", ":memory:");
      await duckdb.runSQL("CREATE TABLE events AS SELECT 12::BIGINT AS label");
      const loaded = await loadAuthorizeModel(
         `source: labels is duckdb.table('events') -> { group_by: label; aggregate: n is count() }`,
         { duckdb },
      );
      try {
         expect(loaded.error).toBeUndefined();
         const ask = (values: string) =>
            loaded.duckdb
               .runSQL(
                  `CREATE OR REPLACE TABLE events AS SELECT * FROM (VALUES ${values}) AS t(label)`,
               )
               .then(() =>
                  queryRows(
                     loaded.model,
                     "run: labels -> { group_by: label; aggregate: t is n.sum() }",
                  ),
               );
         expect(await ask("('12')")).toEqual([{ label: 12n, t: 1 }]);
         expect(await ask("(NULL::VARCHAR)")).toEqual([{ label: null, t: 1 }]);
         for (const text of ["('x0')", "('')"]) {
            const thrown = await ask(text).then(
               () => undefined,
               (error: unknown) => error as Error,
            );
            expect(thrown).toBeInstanceOf(ResultShapeError);
         }
      } finally {
         await loaded.cleanup();
         await duckdb.close();
      }
   });
});
