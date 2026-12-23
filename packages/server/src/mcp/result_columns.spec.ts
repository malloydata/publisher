// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type * as Malloy from "@malloydata/malloy-interfaces";
import {
   buildQueryEnvelope,
   MAX_RESULT_CHARS,
   serializeEnvelope,
} from "./query_envelope";
import { resultColumns } from "./result_columns";

const a = (...values: string[]) => values.map((value) => ({ value }));

/**
 * The schema of a real storefront result (annotations as Malloy writes them,
 * reference ids shortened):
 *
 *    run: order_items -> {
 *       group_by: created_at.month, category
 *       aggregate: total_sales, order_count
 *       nest: top is { group_by: brand; aggregate: total_sales; limit: 2 }
 *    }
 */
const storefront = {
   connection_name: "duckdb",
   schema: {
      fields: [
         {
            kind: "dimension",
            name: "created_at",
            type: { kind: "date_type", timeframe: "month" },
            annotations: a(
               '#(malloy) reference_id = "d9" drill_expression { kind = time_truncation field_reference.name = created_at truncation = month code = "created_at.month" }\n',
            ),
         },
         {
            kind: "dimension",
            name: "category",
            type: { kind: "string_type" },
            annotations: a(
               "#(doc) Product category of the item sold\n",
               '# label="Category"\n',
               "# drill { to=self given=CATEGORY }\n",
               '#(malloy) reference_id = "17" drill_expression { kind = field_reference name = category code = "products.category" }\n',
            ),
         },
         {
            kind: "dimension",
            name: "total_sales",
            type: { kind: "number_type", subtype: "decimal" },
            annotations: a(
               "#(doc) Total revenue\n",
               "# currency\n",
               '# label="Revenue"\n',
               '#(malloy) reference_id = "a4" calculation drill_expression { kind = field_reference name = total_sales }\n',
            ),
         },
         {
            kind: "dimension",
            name: "order_count",
            type: { kind: "number_type", subtype: "integer" },
            annotations: a(
               '# label="Orders"\n',
               '#(malloy) reference_id = "84" calculation drill_expression { kind = field_reference name = order_count }\n',
            ),
         },
         {
            kind: "dimension",
            name: "top",
            type: {
               kind: "array_type",
               element_type: {
                  kind: "record_type",
                  fields: [
                     {
                        name: "brand",
                        type: { kind: "string_type" },
                        annotations: a('# label="Brand"\n'),
                     },
                     {
                        name: "total_sales",
                        type: { kind: "number_type", subtype: "decimal" },
                        annotations: a(
                           '#(malloy) reference_id = "a4" calculation drill_expression { kind = field_reference name = total_sales path = [top] }\n',
                           "# currency=usd0k\n",
                        ),
                     },
                  ],
               },
            },
            annotations: a('#(malloy) reference_id = "n1"\n'),
         },
      ],
   },
} as unknown as Malloy.Result;

describe("resultColumns", () => {
   it("says what each column of a real result is, nest included", () => {
      expect(resultColumns(storefront)).toEqual([
         { name: "created_at", type: "date", timeframe: "month" },
         { name: "category", type: "string", label: "Category" },
         {
            name: "total_sales",
            type: "number",
            subtype: "decimal",
            label: "Revenue",
            measure: true,
            format: "currency",
         },
         {
            name: "order_count",
            type: "number",
            subtype: "integer",
            label: "Orders",
            measure: true,
         },
         {
            name: "top",
            type: "array",
            fields: [
               { name: "brand", type: "string", label: "Brand" },
               {
                  name: "total_sales",
                  type: "number",
                  subtype: "decimal",
                  measure: true,
                  format: "currency = usd0k",
               },
            ],
         },
      ]);
   });

   it("re-spells each format as the renderer reads it, and takes no chart tag for one", () => {
      const columns = resultColumns({
         schema: {
            fields: [
               ["p", '# percent label="Share"\n'],
               ["d", "# duration=minutes\n"],
               ["n", '# number="#,##0.0"\n'],
               ["c", "# currency { scale=m decimals=2 }\n"],
               ["chart", "# bar_chart\n"],
            ].map(([name, tag]) => ({
               kind: "dimension",
               name,
               type: { kind: "number_type" },
               annotations: a(tag),
            })),
         },
      } as unknown as Malloy.Result);
      expect(columns.map((c) => c.format)).toEqual([
         "percent",
         "duration = minutes",
         'number = "#,##0.0"',
         "currency { scale = m decimals = 2 }",
         undefined,
      ]);
      expect(columns[0].label).toBe("Share");
   });

   it("names the zone it is given for a timestamp, a nest's by path, and never a date's", () => {
      const result = {
         schema: {
            fields: [
               {
                  kind: "dimension",
                  name: "at",
                  type: { kind: "timestamp_type", timeframe: "hour" },
               },
               { kind: "dimension", name: "day", type: { kind: "date_type" } },
               {
                  kind: "dimension",
                  name: "tokyo",
                  type: {
                     kind: "array_type",
                     element_type: {
                        kind: "record_type",
                        fields: [
                           { name: "at", type: { kind: "timestamp_type" } },
                        ],
                     },
                  },
               },
            ],
         },
      } as unknown as Malloy.Result;
      const columns = resultColumns(
         result,
         new Map([
            ["at", { timezone: "America/New_York" }],
            ["day", { timezone: "America/New_York" }],
            [
               "tokyo",
               { fields: new Map([["at", { timezone: "Asia/Tokyo" }]]) },
            ],
         ]),
      );
      expect(columns[0]).toEqual({
         name: "at",
         type: "timestamp",
         timeframe: "hour",
         timezone: "America/New_York",
      });
      expect(columns[1]).toEqual({ name: "day", type: "date" });
      expect(columns[2].fields).toEqual([
         { name: "at", type: "timestamp", timezone: "Asia/Tokyo" },
      ]);
      // Given none, it names none, whatever the schema says.
      expect(
         resultColumns({ ...result, query_timezone: "Asia/Tokyo" })[0],
      ).toEqual({ name: "at", type: "timestamp", timeframe: "hour" });
   });

   it("names UTC, so that an absent zone means only not known", () => {
      const [column] = resultColumns(
         {
            schema: {
               fields: [
                  {
                     kind: "dimension",
                     name: "at",
                     type: { kind: "timestamp_type" },
                  },
               ],
            },
         } as unknown as Malloy.Result,
         new Map([["at", { timezone: "UTC" }]]),
      );
      expect(column).toEqual({
         name: "at",
         type: "timestamp",
         timezone: "UTC",
      });
   });

   it("gives a type Malloy does not model the database's own name for it", () => {
      const columns = resultColumns({
         schema: {
            fields: [
               {
                  kind: "dimension",
                  name: "ip",
                  type: { kind: "sql_native_type", sql_type: "inet" },
               },
               {
                  kind: "dimension",
                  name: "x",
                  type: { kind: "sql_native_type" },
               },
            ],
         },
      } as unknown as Malloy.Result);
      expect(columns).toEqual([
         { name: "ip", type: "sql_native", sql_type: "inet" },
         { name: "x", type: "sql_native" },
      ]);
   });

   it("gives an array of scalars its element type", () => {
      const [column] = resultColumns({
         schema: {
            fields: [
               {
                  kind: "dimension",
                  name: "tags",
                  type: {
                     kind: "array_type",
                     element_type: { kind: "string_type" },
                  },
               },
            ],
         },
      } as unknown as Malloy.Result);
      expect(column).toEqual({
         name: "tags",
         type: "array",
         element: { type: "string" },
      });
   });

   it("never reads an @env reference into a label", () => {
      // Set, because an unset variable leaves no label with or without the guard.
      process.env.RESULT_COLUMNS_SPEC_LABEL = "leaked";
      try {
         const [column] = resultColumns({
            schema: {
               fields: [
                  {
                     kind: "dimension",
                     name: "x",
                     type: { kind: "string_type" },
                     annotations: a("# label=@env.RESULT_COLUMNS_SPEC_LABEL\n"),
                  },
               ],
            },
         } as unknown as Malloy.Result);
         expect(column).toEqual({ name: "x", type: "string" });
      } finally {
         delete process.env.RESULT_COLUMNS_SPEC_LABEL;
      }
   });

   it("gives an array of timestamps the zone its elements read in", () => {
      const [column] = resultColumns(
         {
            schema: {
               fields: [
                  {
                     kind: "dimension",
                     name: "times",
                     type: {
                        kind: "array_type",
                        element_type: { kind: "timestamp_type" },
                     },
                  },
               ],
            },
         } as unknown as Malloy.Result,
         new Map([["times", { timezone: "America/New_York" }]]),
      );
      expect(column).toEqual({
         name: "times",
         type: "array",
         element: { type: "timestamp", timezone: "America/New_York" },
      });
   });

   it("names only the format the renderer applies when a column has two", () => {
      const [column] = resultColumns({
         schema: {
            fields: [
               {
                  kind: "dimension",
                  name: "x",
                  type: { kind: "number_type" },
                  annotations: a("# percent\n", "# currency\n"),
               },
            ],
         },
      } as unknown as Malloy.Result);
      expect(column.format).toBe("currency");
   });

   it("lists a column it cannot read by name rather than failing the answer", () => {
      const columns = resultColumns({
         schema: { fields: [{ kind: "dimension", name: "odd" }] },
      } as unknown as Malloy.Result);
      expect(columns).toEqual([{ name: "odd", type: "unknown" }]);
   });

   it("is on the execute_query envelope, ahead of _meta", () => {
      const envelope = buildQueryEnvelope(
         [{ category: "Outerwear" }],
         1000,
         storefront,
      );
      expect(envelope._columns?.map((c) => c.name)).toEqual([
         "created_at",
         "category",
         "total_sales",
         "order_count",
         "top",
      ]);
      expect(Object.keys(envelope).slice(0, 3)).toEqual([
         "rows",
         "_columns",
         "_meta",
      ]);
   });

   describe("the result budget", () => {
      const rows = [{ category: "Outerwear" }, { category: "Jeans" }];
      const build = (r: unknown[], result: Malloy.Result, limit?: number) =>
         buildQueryEnvelope(r, 1000, result, [], limit);
      const sizeOf = (r: unknown[], result: Malloy.Result) =>
         serializeEnvelope(build(r, result, Infinity)).length;

      it("never keeps fewer rows for carrying _columns", () => {
         // The same schema at the same size, with no field `_columns` lists.
         const unlisted = {
            ...storefront,
            schema: {
               fields: storefront.schema.fields.map((field) => ({
                  ...field,
                  kind: "x".repeat(field.kind.length),
               })),
            },
         } as unknown as Malloy.Result;
         const wide = Array.from({ length: 200 }, () => ({
            category: "x".repeat(100),
         }));
         for (const room of [500, 1_000, 5_000, 20_000]) {
            const limit = sizeOf([], unlisted) + room;
            const cut = build(wide, storefront, limit);
            expect(cut._rows_truncated).toBe(true);
            expect("_columns" in cut).toBe(false);
            expect(cut._returned_rows).toBe(
               build(wide, unlisted, limit)._returned_rows,
            );
         }
      });

      it("drops _columns before it drops any row", () => {
         const full = sizeOf(rows, storefront);
         expect(build(rows, storefront, full)._columns).toHaveLength(5);
         const over = build(rows, storefront, full - 1);
         expect("_columns" in over).toBe(false);
         expect(over.rows).toEqual(rows);
         expect(over._rows_truncated).toBeUndefined();
      });

      it("reads no column of an answer already over the budget without them", () => {
         let reads = 0;
         const counted = (fields: number) =>
            ({
               connection_name: "duckdb",
               schema: {
                  fields: Array.from({ length: fields }, (_, i) =>
                     // Not enumerable, so only `_columns` reads it.
                     Object.defineProperty(
                        {
                           kind: "dimension",
                           name: `c${i}`,
                           type: { kind: "string_type" },
                        },
                        "annotations",
                        { get: () => (reads++, []) },
                     ),
                  ),
               },
            }) as unknown as Malloy.Result;
         expect(build(rows, counted(10))._columns).toHaveLength(10);
         expect(reads).toBeGreaterThan(0);
         reads = 0;
         expect("_columns" in build(rows, counted(5_000))).toBe(false);
         expect(reads).toBe(0);
      });

      it("drops _columns when an answer with no rows fits only without it", () => {
         const labels = {
            connection_name: "duckdb",
            schema: {
               fields: Array.from({ length: 10 }, (_, i) => ({
                  kind: "dimension",
                  name: `c${i}`,
                  type: { kind: "string_type" },
                  annotations: a(`# label="${"x".repeat(6_000)}"\n`),
               })),
            },
         } as unknown as Malloy.Result;
         const empty = build([], labels);
         expect(sizeOf([], labels)).toBeGreaterThan(MAX_RESULT_CHARS);
         expect("_columns" in empty).toBe(false);
         expect(serializeEnvelope(empty).length).toBeLessThanOrEqual(
            MAX_RESULT_CHARS,
         );
      });
   });
});
