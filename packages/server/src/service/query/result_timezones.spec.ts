// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { buildQueryEnvelope } from "../../mcp/query_envelope";
import type { ResultColumn } from "../../mcp/result_columns";
import { serializeWithinCaps } from "./query_execution";

// Real queries on DuckDB, through the wrap the server uses: Malloy's own
// schema is what loses a nested zone, so a hand-written one proves nothing.
const connection = new DuckDBConnection("duckdb", ":memory:");
const runtime = new SingleConnectionRuntime({ connection });
const MODEL = `
source: raw is duckdb.sql("""
  select 'x' as c, TIMESTAMP '2025-12-25 05:00:00' as ts,
    {'t': TIMESTAMP '2025-12-25 05:00:00'} as rec
""")
source: denver is raw extend {
  timezone: 'America/Denver'
  dimension: declared_day is ts.day
}
source: paris_days is denver extend { timezone: 'Europe/Paris' } -> {
  group_by: dy is ts.day
}
source: paris_rows is raw -> { timezone: 'Europe/Paris'; group_by: c, ts, dy is ts.day }
source: tokyo_over_paris is paris_days extend { timezone: 'Asia/Tokyo' }
`;

afterAll(() => connection.close());

/** Each timestamp column of `query`, by dotted path: its value and zone. */
async function timestamps(
   query: string,
): Promise<Record<string, { value: string; timezone?: string }>> {
   const result = await runtime.loadModel(MODEL).loadQuery(query).run();
   const { wrapped, timezones } = serializeWithinCaps(result, {
      maxRows: 100,
      maxBytes: 1_000_000,
      source: "model_query",
   });
   const envelope = buildQueryEnvelope(
      result.data.value,
      100,
      wrapped,
      [],
      undefined,
      "server_default",
      null,
      undefined,
      timezones,
   );
   const found: Record<string, { value: string; timezone?: string }> = {};
   const visit = (columns: ResultColumn[], row: unknown, at: string) => {
      for (const column of columns) {
         const path = at + column.name;
         let value = (row as Record<string, unknown>)[column.name];
         if (Array.isArray(value)) value = value[0];
         if (column.fields) visit(column.fields, value, `${path}.`);
         const leaf = column.element ?? column;
         if (leaf.type === "timestamp") {
            found[path] = {
               value: new Date(value as string).toISOString().slice(0, 16),
               ...(leaf.timezone ? { timezone: leaf.timezone } : {}),
            };
         }
      }
   };
   visit(envelope._columns ?? [], (result.data.value as unknown[])[0], "");
   return found;
}

const DENVER_DAY = "2025-12-24T07:00";
const PARIS_DAY = "2025-12-24T23:00";
const UTC_DAY = "2025-12-25T00:00";
const INSTANT = "2025-12-25T05:00";

describe("the zone _columns gives a timestamp", () => {
   it("is a nest's own, two levels down", async () => {
      expect(
         await timestamps(`run: denver -> { nest: a is {
            group_by: c, outer_day is ts.day
            nest: b is { timezone: 'Europe/Paris'; group_by: dy is ts.day }
         } }`),
      ).toEqual({
         "a.outer_day": { value: DENVER_DAY, timezone: "America/Denver" },
         "a.b.dy": { value: PARIS_DAY, timezone: "Europe/Paris" },
      });
   });

   it("is UTC for a nest that sets UTC under a zoned query", async () => {
      expect(
         await timestamps(`run: denver -> { nest: a is {
            group_by: c
            nest: b is { timezone: 'UTC'; group_by: dy is ts.day }
         } }`),
      ).toEqual({ "a.b.dy": { value: UTC_DAY, timezone: "UTC" } });
   });

   it("is UTC when nothing sets one", async () => {
      expect(
         await timestamps("run: raw -> { group_by: ts, dy is ts.day }"),
      ).toEqual({
         ts: { value: INSTANT, timezone: "UTC" },
         dy: { value: UTC_DAY, timezone: "UTC" },
      });
   });

   it("is the source's, not the outer nest's, for a nest that sets none", async () => {
      expect(
         await timestamps(`run: denver -> { nest: a is {
            timezone: 'Asia/Tokyo'
            group_by: c
            nest: b is { group_by: dy is ts.day }
         } }`),
      ).toEqual({
         "a.b.dy": { value: DENVER_DAY, timezone: "America/Denver" },
      });
   });

   it("is the query's for a declared dimension, an aggregate, a record and an array", async () => {
      expect(
         await timestamps(
            "run: denver -> { group_by: declared_day, rec, arr is [ts]; aggregate: m is max(ts.day) }",
         ),
      ).toEqual({
         declared_day: { value: DENVER_DAY, timezone: "America/Denver" },
         "rec.t": { value: INSTANT, timezone: "America/Denver" },
         arr: { value: INSTANT, timezone: "America/Denver" },
         m: { value: DENVER_DAY, timezone: "America/Denver" },
      });
   });

   it.each([
      ["a pick that cuts each value", "pick ts.day when c = 'x' else ts.day"],
      ["a pick with a null", "pick ts.day when (c = 'x' or c = 'y') else null"],
      ["a fallback to another cut", "ts.day ?? ts.day"],
      ["a day already cut, cut again", "greatest(dy.day, ts.day)"],
      ["a computed instant", "(ts + 1 hour).day"],
   ])("is the query's for %s", async (_what, expression) => {
      const found = await timestamps(
         `run: paris_rows -> { timezone: 'America/Denver'; group_by: x is ${expression} }`,
      );
      expect(found).toEqual({
         x: { value: DENVER_DAY, timezone: "America/Denver" },
      });
   });

   it("is a later stage's own when that stage cuts the value", async () => {
      expect(
         await timestamps(
            "run: denver -> { group_by: ts } -> { timezone: 'Europe/Paris'; group_by: dy is ts.day }",
         ),
      ).toEqual({ dy: { value: PARIS_DAY, timezone: "Europe/Paris" } });
   });

   // Malloy's compiled result names one zone for these, and it is not the
   // one the value was cut in, or names none.
   for (const [what, query, path, value] of [
      [
         "a nest of more than one stage",
         "run: denver -> { nest: b is { group_by: ts } -> { timezone: 'Europe/Paris'; group_by: dy is ts.day } }",
         "b.dy",
         PARIS_DAY,
      ],
      [
         "a value an earlier stage cut",
         "run: denver -> { group_by: dy is ts.day } -> { timezone: 'Europe/Paris'; select: dy }",
         "dy",
         DENVER_DAY,
      ],
      [
         "a renamed value from an earlier stage's nest",
         "run: denver -> { nest: b is { timezone: 'Europe/Paris'; group_by: dy is ts.day } } -> { group_by: z is b.dy }",
         "z",
         PARIS_DAY,
      ],
      [
         "a nest an earlier stage built",
         "run: denver -> { nest: b is { group_by: ts } -> { timezone: 'Europe/Paris'; group_by: dy is ts.day } } -> { select: b }",
         "b.dy",
         PARIS_DAY,
      ],
      [
         "a value a query source cut",
         "run: tokyo_over_paris -> { group_by: dy }",
         "dy",
         PARIS_DAY,
      ],
      ...[
         "pick dy when c = 'x' else ts.day",
         "dy ?? ts.day",
         "greatest(dy, ts.day)",
         "greatest(dy.max(), max(ts.day))",
      ].map(
         (expression) =>
            [
               `${expression}, where a query source cut dy in another zone`,
               `run: paris_rows -> { timezone: 'America/Denver'; ${expression.includes("max(") ? "aggregate" : "group_by"}: x is ${expression} }`,
               "x",
               PARIS_DAY,
            ] as const,
      ),
   ] as const) {
      it(`is left out for ${what}`, async () => {
         expect(await timestamps(query)).toEqual({ [path]: { value } });
      });
   }
});
