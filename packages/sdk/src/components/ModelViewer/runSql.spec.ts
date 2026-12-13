// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { runSql } from "./runSql";

describe("runSql", () => {
   it("reads the SQL the run executed from its result", () => {
      const sql = `SELECT base."status" FROM orders.parquet as base\nWHERE base."tenant" IN ('acme')\n`;
      expect(runSql(JSON.stringify({ data: [], sql }))).toBe(
         `SELECT base."status" FROM orders.parquet as base\nWHERE base."tenant" IN ('acme')`,
      );
   });

   it("has none for a result without SQL, an empty one, or one it cannot read", () => {
      expect(runSql(JSON.stringify({ data: [] }))).toBeUndefined();
      expect(runSql(JSON.stringify({ sql: "  " }))).toBeUndefined();
      expect(runSql(JSON.stringify({ sql: 3 }))).toBeUndefined();
      expect(runSql("not json")).toBeUndefined();
      expect(runSql(undefined)).toBeUndefined();
   });
});
