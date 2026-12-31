// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which `where:` over a given that nothing marks is warned of: one that compares it with
 * a computed value, never one that compares it with a plain column.
 */

import { afterAll, describe, expect, it } from "bun:test";
import {
   SingleConnectionRuntime,
   type ModelDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import {
   DialectConnection,
   type StoredDialect,
} from "../../../test_helpers/dialect_connection";
import { accessWarnings } from "../access_warnings";
import { accessReadsOf } from "./access_reads";
import { reachingSources } from "./string_reads";

class Warehouse extends DialectConnection {
   override async fetchTableSchema(name: string, path: string) {
      const table = await super.fetchTableSchema(name, path);
      const fields = [
         ...table.fields,
         { type: "date", name: "placed" },
         {
            type: "record",
            name: "place",
            join: "one",
            fields: [{ type: "string", name: "city" }],
         },
      ] as TableSourceDef["fields"];
      return { ...table, fields };
   }
}

const opened: Warehouse[] = [];
afterAll(async () => {
   for (const one of opened) await one.close();
});

/** What the package says of source `s`, whose tables hold no column that is known to be stored. */
async function warned(source: string, dialect: StoredDialect = "duckdb") {
   const connection = new Warehouse(dialect, process.cwd());
   opened.push(connection);
   const model = new SingleConnectionRuntime({ connection }).loadModel(
      `##! experimental { givens composite_sources sql_functions }
given: G :: string
given: H :: string
given: N :: number
given: D :: date
source: t is wh.table('s.orders')
${source}`,
   );
   const modelDef = (await model.getModel())._modelDef as ModelDef;
   const [reaching] = reachingSources(
      [{ modelPath: "m.malloy", modelDef }],
      [{ modelPath: "m.malloy", name: "s", tables: ["stored@m.malloy"] }],
   );
   const reads = await accessReadsOf(
      reaching!,
      { load: (query) => model.loadQuery(query) },
      () => false,
   );
   return accessWarnings(reads ? [reads] : [], {
      isPlanned: () => true,
      isBound: () => true,
      realTablesOf: () => new Map(),
      built: undefined as never,
   }).map(({ code, message }) => {
      expect(code).toBe("given-may-be-access-rule");
      return /compares (\$\w+ with a value that is .*?), not with/.exec(
         message,
      )?.[1];
   });
}

describe("a `where:` over a given that nothing marks", () => {
   for (const [what, source, dialect] of [
      [
         "a column of a relation that may be a view",
         "source: s is t extend { where: category = $G }",
      ],
      [
         "a text column on Snowflake",
         "source: s is t extend { where: category = $G }",
         "snowflake",
      ],
      [
         "a date on BigQuery",
         "source: s is t extend { where: placed = $D }",
         "standardsql",
      ],
      [
         "a field of a record",
         "source: s is t extend { where: place.city = $G }",
         "standardsql",
      ],
      [
         "a column of SQL",
         `source: s is wh.sql("select category from x") extend { where: category = $G }`,
      ],
      [
         "a column that is renamed, selected and grouped by",
         "source: s is t extend { rename: c is category } -> { select: k is c } -> { group_by: k } extend { where: k = $G }",
      ],
      [
         "a dimension that only names a column",
         "source: s is t extend { dimension: k is (category) where: k = $G }",
      ],
      [
         "a column through a join on a computed value",
         "source: s is t extend { join_one: o is t on o.category = upper(category) where: o.category = $G }",
      ],
      [
         "a column, with a computed value of the given",
         "source: s is t extend { where: category = upper($G) }",
      ],
      [
         "a column that each member of a composite source has",
         "source: s is compose(t, t extend { dimension: more is 1 }) extend { where: category = $G }",
      ],
      [
         "a computed value by another operator than `=` and `in`",
         "source: s is t extend { where: upper(category) != $G, id + 1 > $N, upper(category) ~ f'A%' }",
      ],
      [
         "a column, beside a computed condition",
         "source: s is t extend { where: category = $G, upper(category) = 'A' }",
      ],
      [
         "a column, beside a computed term",
         "source: s is t extend { where: category = $G or upper(category) = 'A' }",
      ],
      [
         "a column, in a source over a computed condition",
         "source: b is t extend { where: upper(category) = 'A' }\nsource: s is b -> { select: category } extend { where: category = $G }",
      ],
   ] as [string, string, StoredDialect?][]) {
      it(`is not warned of where it compares ${what}`, async () => {
         expect(await warned(source, dialect)).toEqual([]);
      });
   }

   const from = (field: string, given = "$G") =>
      `${given} with a value that is computed from \`${field}\``;
   for (const [what, source, expected] of [
      [
         "a cast",
         "source: s is t extend { where: id::string = $G }",
         [from("id")],
      ],
      [
         "a function",
         "source: s is t extend { where: upper(category) = $G }",
         [from("category")],
      ],
      [
         "a value that a list has",
         "source: s is t extend { where: upper(category) in ('A', $G) }",
         [from("category")],
      ],
      [
         "arithmetic",
         "source: s is t extend { where: $N = id + 1 }",
         [from("id", "$N")],
      ],
      [
         "a value made of a column and the given",
         "source: s is t extend { where: concat(category, $G) = 'AB' }",
         [from("category")],
      ],
      [
         "SQL that names no field",
         `source: s is t extend { where: sql_string("category") = $G }`,
         ["$G with a value that is computed"],
      ],
      [
         "a choice that holds the comparison",
         "source: s is t extend { where: pick true when category = $G else false }",
         [from("category")],
      ],
      [
         "a computed dimension",
         "source: s is t extend { dimension: k is upper(category) where: k = $G }",
         [from("category")],
      ],
      [
         "a computed dimension of a join",
         "source: b is t extend { dimension: k is upper(category) }\nsource: s is t extend { join_one: b on b.id = id where: b.k = $G }",
         [from("category")],
      ],
      [
         "a computed dimension through a join on a computed value",
         "source: b is t extend { dimension: k is upper(category) }\nsource: s is t extend { join_one: b on b.category = upper(category) where: b.k = $G }",
         [from("category")],
      ],
      [
         "a value that an earlier stage computes",
         "source: s is t -> { group_by: k is upper(category) } -> { select: k } extend { where: k = $G }",
         [from("category")],
      ],
      [
         "an aggregate of its query",
         "source: s is t -> { group_by: category; aggregate: n is sum(id) } extend { where: n = $N }",
         [from("id", "$N")],
      ],
      [
         "a value that one member of a composite source computes",
         "source: s is compose(t, t extend { except: category } extend { dimension: category is upper(place.city) }) extend { where: category = $G }",
         [from("place.city")],
      ],
      [
         "a function of a field of a record",
         "source: s is t extend { where: upper(place.city) = $G }",
         [from("place.city")],
      ],
      [
         "computed values, each by its own given",
         "source: s is t extend { where: id::string = $G and upper(category) = $H }",
         [from("id"), from("category", "$H")],
      ],
   ] as [string, string, string[]][]) {
      it(`is warned of where it compares ${what}`, async () => {
         expect(await warned(source)).toEqual(expected);
      });
   }
});
