// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Q16: whether a field is modeler-defined or a raw column. The public
 * `Field.isIntrinsic()` reads a `rename:` as intrinsic (a column), and a
 * `dimension:`, including a backquoted one and one inherited through
 * `extend`, as not intrinsic.
 *
 * Malloy issue: none needed.
 * Publisher's `entities/field_helpers.ts isMalloyDefined` (a regex over text
 * sliced by UTF-16 offsets) can be deleted for `!field.isIntrinsic()`, once
 * Publisher decides whether a rename is a dimension (it calls one a dimension
 * today). This pins the public answer.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("Q16: Field.isIntrinsic", () => {
   it("calls a rename intrinsic and a dimension not", async () => {
      const model = await new SingleConnectionRuntime({ connection: conn })
         .loadModel(
            `source: s is duckdb.sql("select 1 as x, 2 as z, 3 as w") extend {
  rename: y is x
  dimension: d is z + 1
  dimension: \`we ird\` is w
}
source: t is s extend { dimension: e is d }`,
         )
         .getModel();
      const intrinsic = (source: string) =>
         Object.fromEntries(
            model
               .getExploreByName(source)
               .allFields.filter((f) => f.isAtomicField())
               .map((f) => [f.name, f.isIntrinsic()]),
         );
      const s = { z: true, w: true, y: true, d: false, "we ird": false };
      expect(intrinsic("s")).toEqual(s);
      expect(intrinsic("t")).toEqual({ ...s, e: false });
   });
});
