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
import { setEventLoopYieldBudgetMsForTesting } from "../service/core/event_loop_yield";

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
   it("says what each column of a real result is, nest included", async () => {
      expect(await resultColumns(storefront)).toEqual([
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

   it("re-spells each format as the renderer reads it, and takes no chart tag for one", async () => {
      const columns = await resultColumns({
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

   it("names the zone it is given for a timestamp, a nest's by path, and never a date's", async () => {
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
      const columns = await resultColumns(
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
         (await resultColumns({ ...result, query_timezone: "Asia/Tokyo" }))[0],
      ).toEqual({ name: "at", type: "timestamp", timeframe: "hour" });
   });

   it("names UTC, so that an absent zone means only not known", async () => {
      const [column] = await resultColumns(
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

   it("gives a type Malloy does not model the database's own name for it", async () => {
      const columns = await resultColumns({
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

   it("gives an array of scalars its element type", async () => {
      const [column] = await resultColumns({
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

   it("never reads an @env reference into a label", async () => {
      // Set, because an unset variable leaves no label with or without the guard.
      process.env.RESULT_COLUMNS_SPEC_LABEL = "leaked";
      try {
         const [column] = await resultColumns({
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

   it("gives an array of timestamps the zone its elements read in", async () => {
      const [column] = await resultColumns(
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

   it("names only the format the renderer applies when a column has two", async () => {
      const [column] = await resultColumns({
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

   it("lists a column it cannot read by name rather than failing the answer", async () => {
      const columns = await resultColumns({
         schema: { fields: [{ kind: "dimension", name: "odd" }] },
      } as unknown as Malloy.Result);
      expect(columns).toEqual([{ name: "odd", type: "unknown" }]);
   });

   it("is on the execute_query envelope, ahead of _meta", async () => {
      const envelope = await buildQueryEnvelope(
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
      const sizeOf = async (r: unknown[], result: Malloy.Result) =>
         serializeEnvelope(await build(r, result, Infinity)).length;
      /** `count` columns that each carry `annotation`. */
      const columnsWith = (count: number, ...annotation: string[]) =>
         ({
            connection_name: "duckdb",
            schema: {
               fields: Array.from({ length: count }, (_, i) => ({
                  kind: "dimension",
                  name: `c${i}`,
                  type: { kind: "string_type" },
                  annotations: a(...annotation),
               })),
            },
         }) as unknown as Malloy.Result;

      it("drops a row, not _columns, from an answer one character over", async () => {
         const full = await sizeOf(rows, storefront);
         const fits = await build(rows, storefront, full);
         expect(fits.rows).toEqual(rows);
         expect(fits).not.toHaveProperty("_rows_truncated");
         // The markers count too, so the limit must have room for them.
         const many = Array.from({ length: 50 }, (_, i) => ({ category: i }));
         const limit = (await sizeOf(many, storefront)) - 1;
         const over = await build(many, storefront, limit);
         expect(over._columns).toEqual(fits._columns);
         expect(over._rows_truncated).toBe(true);
         expect(over._total_rows).toBe(50);
         expect(over._returned_rows).toBe((over.rows as unknown[]).length);
         expect(over._returned_rows).toBeLessThan(50);
         expect(over._returned_rows).toBeGreaterThan(0);
         expect(over.warning).toContain("of 50 rows");
         expect(serializeEnvelope(over).length).toBeLessThanOrEqual(limit);
      });

      it("keeps as many rows as fit, whatever their sizes", async () => {
         const uneven = Array.from({ length: 60 }, (_, i) => ({
            category: "é\n".repeat((i * 37) % 90),
            ...(i % 3 === 0 && { top: [{ n: BigInt(i) }, {}] }),
         }));
         for (const room of [900, 1_500, 4_000, 9_000]) {
            const limit = (await sizeOf([], storefront)) + room;
            const cut = await build(uneven, storefront, limit);
            const kept = cut._returned_rows as number;
            expect(kept).toBeLessThan(60);
            // Measured as fitToBudget does: the widest warning and count.
            const sizeWith = (n: number) =>
               serializeEnvelope({
                  ...cut,
                  rows: uneven.slice(0, n),
                  _returned_rows: 60,
                  warning: "x".repeat(
                     `No rows fit the result size limit: the first of 60 rows is too large to send on its own. This is NOT an empty result and does not mean nothing matched. Select fewer columns, or truncate the oversized field, then run it again.`
                        .length,
                  ),
               }).length;
            expect(sizeWith(kept)).toBeLessThanOrEqual(limit);
            expect(sizeWith(kept + 1)).toBeGreaterThan(limit);
         }
      });

      it("keeps _columns when no row fits", async () => {
         const limit = (await sizeOf([], storefront)) + 1_000;
         const cut = await build(
            [{ category: "x".repeat(5_000) }, { category: "Jeans" }],
            storefront,
            limit,
         );
         expect(cut.rows).toEqual([]);
         expect(cut._columns).toHaveLength(5);
         expect(cut._rows_truncated).toBe(true);
         expect(cut._total_rows).toBe(2);
         expect(cut._returned_rows).toBe(0);
         expect(cut.warning).toContain("No rows fit the result size limit");
      });

      it("sends a schema over the limit whole, and marks the dropped rows", async () => {
         const wide = columnsWith(10, `# label="${"x".repeat(6_000)}"\n`);
         const empty = await build([], wide);
         expect(serializeEnvelope(empty).length).toBeGreaterThan(
            MAX_RESULT_CHARS,
         );
         expect(empty._columns).toHaveLength(10);
         expect(empty).not.toHaveProperty("_rows_truncated");

         const cut = await build([{ c0: "a" }], wide);
         expect(cut.rows).toEqual([]);
         expect(cut._columns).toEqual(empty._columns);
         expect(cut._meta).toEqual(empty._meta);
         expect(cut._rows_truncated).toBe(true);
         expect(cut._total_rows).toBe(1);
         expect(cut._returned_rows).toBe(0);
         expect(cut.warning).toContain("NOT an empty result");
      });

      it("gives the event loop turns while it reads a very wide result", async () => {
         const previous = setEventLoopYieldBudgetMsForTesting(0);
         try {
            let turns = 0;
            let done = false;
            const count = () => {
               turns++;
               if (!done) setImmediate(count);
            };
            setImmediate(count);
            const wide = await build(rows, columnsWith(200, "# currency\n"));
            done = true;
            expect(wide._columns).toHaveLength(200);
            expect(turns).toBeGreaterThanOrEqual(200);
         } finally {
            setEventLoopYieldBudgetMsForTesting(previous);
         }
      });

      it("leaves out a format longer than 1,000 characters", async () => {
         const format = async (tag: string) =>
            (await resultColumns(columnsWith(1, `# ${tag}\n`)))[0].format;
         const list = (n: number) => `[${Array(n).fill("ab").join(", ")}]`;
         expect(await format(`currency = ${list(100)}`)).toBe(
            `currency = ${list(100)}`,
         );
         expect(await format(`currency = ${list(260)}`)).toBeUndefined();
         expect(await format(`currency = ${list(1_500)}`)).toBeUndefined();
         const properties = Array.from({ length: 700 }, (_, i) => `p${i}=1`);
         expect(
            await format(`currency { ${properties.join(" ")} }`),
         ).toBeUndefined();
         // The rest of the column is still read.
         const [column] = await resultColumns(
            columnsWith(1, `# label=x currency = ${list(1_500)}\n`),
         );
         expect(column).toEqual({ name: "c0", type: "string", label: "x" });
      });

      it("keeps measure on a column with many other #(malloy) lines", async () => {
         const other = `#(malloy) drill_expression { name = "${"x".repeat(1_000)}" }\n`;
         const [column] = await resultColumns(
            columnsWith(1, "#(malloy) calculation\n", ...Array(9).fill(other)),
         );
         expect(column.measure).toBe(true);
      });

      it("does not parse a column whose tag lines together pass the parser's bound", async () => {
         const line = `# label="${"x".repeat(1_000)}"\n`;
         const label = async (count: number) =>
            (await resultColumns(columnsWith(1, ...Array(count).fill(line))))[0]
               .label;
         expect(await label(7)).toHaveLength(1_000);
         expect(await label(9)).toBeUndefined();
      });
   });
});
