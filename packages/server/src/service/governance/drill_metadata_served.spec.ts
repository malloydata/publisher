// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The drill metadata of a result as the query route serves it: the model's
// own declarations reach the correction, so a computed dimension's
// definition is never sent (#2043). drill_metadata.spec.ts pins the rules.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { unrecordedAudit } from "./access_record";
import { modelFromFile } from "../../test_helpers/model_from_file";

const MODEL = `##! experimental.access_modifiers
source: coupons is duckdb.sql("""
  select 1 as id, 'SAVE10' as discount_code union all select 2, NULL
""") include {
  public: id
  private: discount_code
} extend {
  dimension: has_discount is discount_code is not null
  view: by_discount is { group_by: has_discount; aggregate: n is count() }
}
`;

let dir: string;
let duckdb: DuckDBConnection;

beforeAll(async () => {
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "drill-served-"));
   await fs.writeFile(path.join(dir, "model.malloy"), MODEL);
   duckdb = new DuckDBConnection("duckdb", ":memory:");
});
afterAll(async () => {
   await duckdb.close();
   await fs.rm(dir, { recursive: true, force: true });
});

describe("a served result's drill metadata", () => {
   const cases: [string, string][] = [
      ["a view of a model source", "run: coupons -> by_discount"],
      [
         "a source the query's own text declares",
         "source: mine is coupons extend {}\nrun: mine -> by_discount",
      ],
      [
         "a group_by on a source the query's own text declares",
         "source: mine is coupons\nrun: mine -> { group_by: has_discount }",
      ],
   ];
   for (const [name, query] of cases) {
      it(`${name}: names a computed dimension, and carries no definition`, async () => {
         const model = await modelFromFile({
            packageName: "pkg",
            packagePath: dir,
            modelPath: "model.malloy",
            connections: new Map<string, Connection>([["duckdb", duckdb]]),
         });
         const { result } = await model.runQuery(unrecordedAudit(), {
            query,
            responseShape: "full",
         });
         const schema = JSON.stringify(result.schema);
         expect(schema).toContain("`has_discount`");
         expect(schema).not.toContain("discount_code");
      });
   }
});
