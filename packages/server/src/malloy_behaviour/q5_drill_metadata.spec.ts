// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Q5: four rules in the drill metadata `API.util.wrapResult` writes are
 * wrong, so "the rows behind this value", built from the root's `drillable`
 * and each dimension's `drill_expression.code`, are the wrong rows:
 *
 * 1. the root of a pipeline of more than one stage is marked `drillable`;
 * 2. a computed dimension declared in a joined source gets its declaration
 *    text (`created_at.year`) as its code, which reads the root's field;
 * 3. an unnamed time truncation gets the bare field (`created_at`) as its
 *    code, losing the truncation and, through a join, the join path;
 * 4. a column named like a keyword (`now`, `true`) gets its bare name as its
 *    code, which reads as the keyword, not the column.
 *
 * Malloy issue: malloydata/malloy#3325.
 * When this fails, delete the four rules in Publisher's
 * `drill_metadata.ts correctDrillMetadata`. The stored-column rule stays.
 */

import { API, SingleConnectionRuntime } from "@malloydata/malloy";
import { parseAnnotation } from "@malloydata/malloy-tag";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const materializer = new SingleConnectionRuntime({ connection: conn })
   .loadModel(`
source: users is duckdb.sql("""
  select 'West' as region_key, TIMESTAMP '2024-03-01 00:00:00' as created_at
""") extend {
  dimension: signup_year is created_at.year
}
source: orders is duckdb.sql("""
  select 'West' as region, TIMESTAMP '2026-01-15 10:00:00' as created_at
""") extend {
  measure: order_count is count()
  join_one: users is users on region = users.region_key
  view: by_user is { group_by: users.signup_year; aggregate: order_count }
  view: by_month is { group_by: created_at.month; aggregate: order_count }
  view: staged is { group_by: region; aggregate: order_count } -> { select: region }
}
source: keywords is duckdb.sql("""select true as "true", TIMESTAMP '2021-01-01' as "now" """)
`);

async function drill(query: string) {
   const wrapped = API.util.wrapResult(
      await materializer.loadQuery(query).run(),
   );
   const read = (annotations?: { value: string }[]) =>
      parseAnnotation(
         (annotations ?? [])
            .map((a) => a.value)
            .filter((v) => v.startsWith("#(malloy) ")),
      ).tag;
   return {
      drillable: read(wrapped.annotations).has("drillable"),
      code: (name: string) =>
         read(
            wrapped.schema.fields.find((f) => f.name === name)?.annotations,
         ).text("drill_expression", "code"),
   };
}

describe("Q5: drill metadata in a wrapped result", () => {
   it("1. marks the root of a two-stage pipeline drillable", async () => {
      expect((await drill("run: orders -> staged")).drillable).toBe(true);
   });

   it("2. codes a joined computed dimension by its declaration text", async () => {
      expect((await drill("run: orders -> by_user")).code("signup_year")).toBe(
         "created_at.year",
      );
   });

   it("3. codes an unnamed truncation as the bare field", async () => {
      expect((await drill("run: orders -> by_month")).code("created_at")).toBe(
         "created_at",
      );
      expect(
         (
            await drill(
               "run: orders -> { group_by: users.created_at.year; aggregate: order_count }",
            )
         ).code("created_at"),
      ).toBe("created_at");
   });

   it("4. codes a column named like a keyword by its bare name", async () => {
      const { code } = await drill(
         "run: keywords -> { group_by: `true`, `now` }",
      );
      expect(code("true")).toBe("true");
      expect(code("now")).toBe("now");
   });
});
