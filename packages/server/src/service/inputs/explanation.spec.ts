// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Explore,
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import { isFieldHidden } from "../entities/field_helpers";
import type { InputContract } from "./contract";
import {
   type BrokenInput,
   callerFinding,
   operatorFinding,
} from "./explanation";
import type { BrokenColumn, Finding } from "./judge";

let wh: DuckDBConnection;

beforeAll(async () => {
   wh = new DuckDBConnection("wh", ":memory:");
   await wh.runSQL(
      "CREATE TABLE t_orders AS SELECT 1 AS id, 2 AS c_amount, 'x' AS c_note, 3 AS cust, {'city': 'y'} AS c_rec",
   );
   await wh.runSQL("CREATE TABLE t_people AS SELECT 1 AS id, 'n' AS c_name");
});
afterAll(() => wh.close());

function compiled(text: string) {
   const url = testFileURL("m.malloy");
   return new Runtime({
      urlReader: new InMemoryURLReader(new Map([[url, text]])),
      connections: new FixedConnectionMap(new Map([["wh", wh]]), "wh"),
   })
      .loadModel(new URL(url))
      .getModel();
}

/** The source `s` of `text`, compiled. */
async function sourceOf(text: string, hasAccessRule = false) {
   const model = await compiled(text);
   return { name: "s", def: model._modelDef.contents["s"], hasAccessRule };
}

const inputOf = (
   handle: string,
   types: Record<string, string>,
): InputContract => ({
   connectionName: "wh",
   handle,
   kind: "table",
   origin: "inferred",
   columns: Object.entries(types).map(([name, type]) => ({ name, type })),
   schema: { dialect: "duckdb" },
});
const ORDERS = inputOf("t_orders", {
   id: "number",
   c_amount: "number",
   c_note: "string",
   cust: "number",
   c_rec: "record",
});
const PEOPLE = inputOf("t_people", { id: "number", c_name: "string" });

const columns = (
   input: InputContract,
   ...broken: BrokenColumn[]
): BrokenInput => ({ input, finding: { kind: "columns", columns: broken } });
const AMOUNT_GONE = columns(ORDERS, { name: "c_amount", expected: "INTEGER" });
const AMOUNT_TEXT = columns(ORDERS, {
   name: "c_amount",
   expected: "INTEGER",
   found: "VARCHAR",
});

/** The names of the fields that a break of `broken` tells a caller of `s`. */
const told = async (text: string, ...broken: BrokenInput[]) =>
   callerFinding(broken, await sourceOf(text)).fields?.map((f) => f.name);

const LED: Finding = {
   kind: "resolves_elsewhere",
   asked: "d.t",
   held: "p.d.t",
   now: "q.d.t",
};

describe("the caller's part of a broken input", () => {
   it("names the fields that read the column, with Malloy's types, and nothing of the database", async () => {
      const source = await sourceOf(
         `source: s is wh.table('t_orders') extend {
            rename: amount is c_amount
            dimension: twice is amount * 2
            dimension: note is upper(c_note)
            measure: total is twice.sum()
            view: v is { group_by: twice }
         }`,
      );
      const found = callerFinding([AMOUNT_TEXT], source);
      const types = { expected: "number", found: "string" };
      expect(found).toMatchObject({
         scope: "source",
         code: "load-type-field-mismatch",
         cause: "origin",
         fixedBy: "data_owner",
         location: { sourceName: "s" },
      });
      expect(found.fields).toEqual([
         { name: "amount", ...types },
         { name: "twice", ...types },
         { name: "total", ...types },
      ]);
      expect(JSON.stringify(found)).not.toMatch(
         /t_orders|c_amount|"wh"|INTEGER|VARCHAR|detail/,
      );
   });

   it("has no type found for a column that is gone, which leads where others only changed", async () => {
      const found = callerFinding(
         [
            columns(
               ORDERS,
               { name: "id", expected: "INTEGER", found: "VARCHAR" },
               { name: "c_amount", expected: "INTEGER" },
            ),
         ],
         await sourceOf("source: s is wh.table('t_orders')"),
      );
      expect(found.code).toBe("load-type-field-missing");
      expect(found.fields).toEqual([
         { name: "id", expected: "number", found: "string" },
         { name: "c_amount", expected: "number" },
      ]);
   });

   it("tells of an earlier release's refusal by its code, and that no check has read the input since", async () => {
      const source = await sourceOf("source: s is wh.table('t_orders')");
      const code = "load-type-field-mismatch";
      const finding = {
         kind: "refused_before",
         code,
         cause: "origin",
      } as const;
      const found = callerFinding([{ input: ORDERS, finding }], source);
      expect(found).toMatchObject({
         code,
         cause: "origin",
         fixedBy: "operator",
      });
      expect(found.message).toContain("no check has read it since");
      expect(JSON.stringify(found)).not.toContain("t_orders");
   });

   it("tells the operator of a column that only the catalog no longer lists, unless another is gone", async () => {
      const hidden = {
         name: "c_amount",
         expected: "INTEGER",
         unlisted: true as const,
      };
      const source = await sourceOf("source: s is wh.table('t_orders')");
      const broken = columns(ORDERS, hidden);
      const found = callerFinding([broken], source);
      expect(found).toMatchObject({
         code: "load-type-field-missing",
         fixedBy: "operator",
         message: expect.stringContaining("catalog no longer lists a column"),
         why: expect.stringContaining("publish a new version"),
      });
      expect(operatorFinding(broken, "s").why).toContain(
         "Column c_amount, of type INTEGER, is no longer listed by the database's catalog.",
      );
      const gone = { name: "id", expected: "INTEGER" };
      expect(
         callerFinding([columns(ORDERS, hidden, gone)], source).fixedBy,
      ).toBe("data_owner");
   });

   it("reads a nested type by its text", async () => {
      const typed = async (found: string) =>
         callerFinding(
            [columns(ORDERS, { name: "c_rec", expected: "STRUCT", found })],
            await sourceOf(
               "source: s is wh.table('t_orders') extend { dimension: city is c_rec.city }",
            ),
         ).fields;
      const both = (found: string) => [
         { name: "city", expected: "record", found },
         { name: "c_rec", expected: "record", found },
      ];
      expect(await typed("STRUCT(a INTEGER)")).toEqual(both("record"));
      expect(await typed("STRUCT(a INTEGER)[]")).toEqual(both("array"));
   });

   it("follows a join, by the path a query names", async () => {
      const joined = `source: p is wh.table('t_people')
         source: s is wh.table('t_orders') extend {
            join_one: p on p.id = cust
            dimension: who is p.c_name
         }`;
      const name = { name: "c_name", expected: "VARCHAR" };
      expect(await told(joined, columns(PEOPLE, name))).toEqual([
         "who",
         "p.c_name",
      ]);
      // The same column name in another table is another column.
      expect(
         await told(
            joined,
            columns(ORDERS, { name: "id", expected: "INTEGER" }),
         ),
      ).toEqual(["id"]);
   });

   it("says nothing of a field the caller may not list, nor that there is one", async () => {
      const source = (body: string) =>
         `##! experimental.access_modifiers
         source: p is wh.table('t_people')
         # hidden=["tagged"]
         source: s is wh.table('t_orders') include { public: *; internal: c_amount } extend {
            join_one: p on p.id = cust
            private dimension: secret is c_amount
            dimension: tagged is c_amount
            ${body}
         }`;
      const some = await sourceOf(source("dimension: shown is secret + 1"));
      const found = callerFinding([AMOUNT_GONE], some);
      expect(found.fields).toEqual([{ name: "shown" }]);
      expect(JSON.stringify(found)).not.toMatch(/secret|tagged|amount/);
      // Every one of them hidden: only the source, never an empty list.
      const hidden = await sourceOf(source(""));
      const none = callerFinding([AMOUNT_GONE], hidden);
      expect(none).not.toHaveProperty("fields");
      expect(none.message).toBe("Something that source s reads has changed.");
      // Nor whether it is gone or changed.
      expect(none).toEqual(callerFinding([AMOUNT_TEXT], hidden));
      expect(found).toEqual({
         ...callerFinding([AMOUNT_TEXT], some),
         fields: [{ name: "shown" }],
      });
   });

   it("tells nothing of a column that no shown field reads, beside one that is shown", async () => {
      const source = await sourceOf(
         `##! experimental.access_modifiers
         source: s is wh.table('t_orders') include { public: *; internal: c_amount } extend {
            dimension: both is c_amount + id
         }`,
      );
      const id = { name: "id", expected: "INTEGER", found: "VARCHAR" };
      const listed = { ...columns(ORDERS, id), changedAt: new Date(1000) };
      const alone = callerFinding([listed], source);
      expect(alone).toMatchObject({
         code: "load-type-field-mismatch",
         changedAt: "1970-01-01T00:00:01.000Z",
      });
      const unlisted = { ...AMOUNT_GONE, changedAt: new Date(2000) };
      expect(callerFinding([unlisted, listed], source)).toEqual(alone);
   });

   it("hides what the field list hides, where a source and its base both have the tag", async () => {
      const text = `# hidden=["c_note"]
         source: base is wh.table('t_orders')
         # hidden=["c_note", "c_amount"]
         source: wider is base extend {}
         # hidden=["id"]
         source: s is wider extend { join_one: w is wider on w.id = cust }`;
      const model = await compiled(text);
      const listed = (name: string, prefix = "") =>
         (prefix === ""
            ? model.getExploreByName(name)
            : (model.getExploreByName("s").getFieldByName("w") as Explore)
         ).allFields
            .filter((f) => f.isAtomicField() && !isFieldHidden(f))
            .map((f) => prefix + f.name);
      const every = columns(
         ORDERS,
         // A record is a source of its own to the field list.
         ...ORDERS.columns
            .filter(({ name }) => name !== "c_rec")
            .map(({ name }) => ({ name, expected: "INTEGER" })),
      );
      const wider = {
         name: "wider",
         def: model._modelDef.contents["wider"],
         hasAccessRule: false,
      };
      const names = (source: typeof wider) =>
         callerFinding([every], source)
            .fields?.map((f) => f.name)
            .sort();
      expect(names(wider)).toEqual(listed("wider").sort());
      expect(names(wider)).not.toContain("c_amount");
      expect(names(await sourceOf(text))).toEqual(
         [...listed("s"), ...listed("s", "w.")].sort(),
      );
   });

   it("gives the type of a column only where the caller may list it, or the field is that column", async () => {
      const fields = async (body: string, broken = AMOUNT_TEXT) =>
         callerFinding(
            [broken],
            await sourceOf(
               `##! experimental.access_modifiers
               source: s is wh.table('t_orders') include {
                  public: *; internal: c_amount, c_rec
               } extend { ${body} }`,
            ),
         ).fields;
      const types = { expected: "number", found: "string" };
      const computed = `
         dimension: more is c_amount + 1
         measure: total is c_amount.sum()`;
      expect(await fields(computed)).toEqual([
         { name: "more" },
         { name: "total" },
      ]);
      // A public field that is the column tells its type to everyone.
      expect(await fields(`${computed} dimension: amount is c_amount`)).toEqual(
         [
            { name: "more", ...types },
            { name: "total", ...types },
            { name: "amount", ...types },
         ],
      );
      // One value of a record is not the record.
      expect(
         await fields(
            "dimension: city is c_rec.city",
            columns(ORDERS, {
               name: "c_rec",
               expected: "STRUCT",
               found: "VARCHAR",
            }),
         ),
      ).toEqual([{ name: "city" }]);
   });

   it("says nothing of a join the caller may not enter", async () => {
      expect(
         await told(
            `##! experimental.access_modifiers
            source: p is wh.table('t_people')
            source: s is wh.table('t_orders') extend {
               private join_one: p on p.id = cust
            }`,
            columns(PEOPLE, { name: "c_name", expected: "VARCHAR" }),
         ),
      ).toBeUndefined();
   });

   it("still gives the reason where what a field reads cannot be shown", async () => {
      const texts = [
         `##! experimental.sql_functions
         source: s is wh.table('t_orders') extend {
            except: c_amount
            dimension: raw is sql_number("id + 1")
         }`,
         "source: s is wh.table('t_orders') -> { group_by: c_amount }",
         `##! experimental.composite_sources
         source: s is compose(wh.table('t_orders'), wh.table('t_people'))`,
      ];
      for (const text of texts) {
         const found = callerFinding([AMOUNT_TEXT], await sourceOf(text));
         expect(found).not.toHaveProperty("fields");
         expect(found.message).toBe(
            "Something that source s reads has changed.",
         );
      }
   });

   it("names no field where the pattern of what is hidden cannot be read", async () => {
      const source = await sourceOf(
         "# hidden.pattern='('\nsource: s is wh.table('t_orders')",
      );
      expect(callerFinding([AMOUNT_GONE], source)).not.toHaveProperty("fields");
   });

   it("explains two types that read the same, only where it shows them", async () => {
      const smaller = columns(ORDERS, {
         name: "c_amount",
         expected: "BIGINT",
         found: "INTEGER",
      });
      const text = "source: s is wh.table('t_orders')";
      const shown = callerFinding([smaller], await sourceOf(text));
      expect(shown.fields).toEqual([
         { name: "c_amount", expected: "number", found: "number" },
      ]);
      expect(shown.why).toContain("now holds less");
      const ruled = callerFinding([smaller], await sourceOf(text, true));
      expect(ruled.why).not.toContain("now holds less");
   });

   it("names no field of a source with an access rule", async () => {
      const source = await sourceOf("source: s is wh.table('t_orders')", true);
      expect(callerFinding([AMOUNT_GONE], source)).not.toHaveProperty("fields");
   });

   it("tells of the input that cannot be read at all first, and when it changed", async () => {
      const source = await sourceOf("source: s is wh.table('t_orders')");
      const gone: BrokenInput = {
         input: PEOPLE,
         finding: { kind: "gone" },
         changedAt: new Date(1000),
      };
      const found = callerFinding(
         [{ ...AMOUNT_GONE, changedAt: new Date(2000) }, gone],
         source,
      );
      expect(found).toMatchObject({
         code: "load-table-missing",
         changedAt: "1970-01-01T00:00:01.000Z",
         message:
            "An input of source s is gone, or this login may no longer read it.",
      });
      expect(found).not.toHaveProperty("fields");
      expect(callerFinding([AMOUNT_GONE], source)).not.toHaveProperty(
         "changedAt",
      );
   });

   it("names no source and no field where the caller may not see the source", async () => {
      const source = await sourceOf("source: s is wh.table('t_orders')");
      const unnamed = { ...source, name: undefined };
      const findings: Finding[] = [
         AMOUNT_GONE.finding,
         AMOUNT_TEXT.finding,
         { kind: "gone" },
         { kind: "sql_refused" },
         { kind: "connection_removed" },
         { kind: "dialect_changed", expected: "duckdb", found: "postgres" },
         LED,
      ];
      for (const finding of findings) {
         const found = callerFinding([{ input: ORDERS, finding }], unnamed);
         expect(found).not.toHaveProperty("location");
         expect(found).not.toHaveProperty("fields");
         expect(found.message).not.toMatch(/undefined|source s\b/);
      }
   });

   it("sends a break of the connection to the operator", async () => {
      const source = await sourceOf("source: s is wh.table('t_orders')");
      const findings: Finding[] = [
         { kind: "connection_removed" },
         { kind: "dialect_changed", expected: "duckdb", found: "postgres" },
         LED,
      ];
      for (const finding of findings) {
         const found = callerFinding([{ input: ORDERS, finding }], source);
         expect(found).toMatchObject({
            cause: "connection",
            fixedBy: "operator",
         });
         expect(JSON.stringify(found)).not.toMatch(
            /t_orders|"wh"|postgres|p\.d|q\.d/,
         );
      }
   });
});

describe("the operator's part of a broken input", () => {
   it("says the same, with the connection, the table and its columns", async () => {
      const found = operatorFinding(AMOUNT_GONE, "s");
      expect(found).toMatchObject({
         code: "load-type-field-missing",
         location: { sourceName: "s" },
         detail: {
            connection: "wh",
            table: "t_orders",
            tableColumns: ["c_amount"],
         },
      });
      expect(found.why).toEndWith("Column c_amount, of type INTEGER, is gone.");
      expect(found).not.toHaveProperty("fixedBy");
      expect(operatorFinding(AMOUNT_TEXT, "s").why).toEndWith(
         "Column c_amount was INTEGER and is VARCHAR now.",
      );
      const dialect: Finding = {
         kind: "dialect_changed",
         expected: "duckdb",
         found: "postgres",
      };
      expect(
         operatorFinding({ input: ORDERS, finding: dialect }, "s").why,
      ).toEndWith("The connection was duckdb and is postgres now.");
   });

   it("says where a name led and leads, or that it leads to no table", () => {
      const said = operatorFinding({ input: ORDERS, finding: LED }, "s");
      expect(said.code).toBe("load-table-resolves-elsewhere");
      expect(said.message).toBe(
         "A table name that source s uses leads to another table now.",
      );
      expect(said.why).toEndWith(
         "On connection wh, d.t was read at p.d.t, and leads to q.d.t now.",
      );
      const nowhere = { ...LED, now: null };
      expect(
         operatorFinding({ input: ORDERS, finding: nowhere }, "s").why,
      ).toEndWith("and leads to no table now.");
   });

   it("has Malloy's own code where a declared type names the column, and only there", () => {
      const codeOf = (broken: BrokenInput) =>
         operatorFinding(broken, "s").detail?.compilerCode;
      const declared = (broken: BrokenInput): BrokenInput => ({
         ...broken,
         input: { ...broken.input, origin: "declared" },
      });
      expect(codeOf(declared(AMOUNT_GONE))).toBe("user-type-field-missing");
      expect(codeOf(declared(AMOUNT_TEXT))).toBe("user-type-type-mismatch");
      expect(codeOf(AMOUNT_GONE)).toBeUndefined();
   });

   it("says to name each column, where another has the name of one that is gone", async () => {
      const broken = columns(ORDERS, {
         name: "c_amount",
         expected: "INTEGER",
         shared: true,
      });
      const said = callerFinding(
         [broken],
         await sourceOf("source: s is wh.table('t_orders')"),
      );
      expect(said).toMatchObject({
         code: "load-type-field-missing",
         fixedBy: "author",
      });
      expect(said.why).toContain("`AS <name>` in the SQL text, and publish");
      expect(operatorFinding(broken, "s").why).toEndWith(
         "The input had several columns named c_amount, and has fewer now.",
      );
   });

   it("names a raw SQL input by its handle, and no table", () => {
      const input: InputContract = { ...ORDERS, handle: "sql:q", kind: "sql" };
      const { detail } = operatorFinding(
         { input, finding: { kind: "gone" } },
         "s",
      );
      expect(detail).toMatchObject({ virtualName: "sql:q" });
      expect(detail).not.toHaveProperty("table");
      expect(detail).not.toHaveProperty("tableColumns");
   });
});
