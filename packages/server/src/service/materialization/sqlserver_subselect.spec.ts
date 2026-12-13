// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { subselectFor } from "./subselect";

const sqlserverSubselect = subselectFor("sqlserver");

describe("SQL Server's subselect", () => {
   it("wraps a plain SELECT as a derived table", () => {
      expect(sqlserverSubselect("SELECT 1 AS x;", "__o")).toEqual({
         with: "",
         from: "FROM (\nSELECT 1 AS x\n) AS __o",
      });
   });

   it("hoists a WITH list and makes the final statement one more CTE", () => {
      const sql = `WITH __stage0 AS (
  SELECT base."name" as "name", COUNT(*) as "n" FROM db.dbo.t as base GROUP BY base."name"
), [two (x)] (x) AS (SELECT ')' AS x -- a ) in a comment
)
SELECT base."name" as "name" FROM __stage0 as base ORDER BY 1 OFFSET 0 ROWS`;
      const sub = sqlserverSubselect(sql, "__o");
      expect(sub.from).toBe("FROM __o");
      expect(sub.with).toBe(
         `${sql.slice(0, sql.indexOf("\nSELECT base"))},\n__o AS (\nSELECT base."name" as "name" FROM __stage0 as base ORDER BY 1 OFFSET 0 ROWS\n)\n`,
      );
   });

   it("leaves a WITH it cannot read as a CTE list to the derived table, which SQL Server refuses", () => {
      expect(sqlserverSubselect("WITH x AS (SELECT 1", "__o").with).toBe("");
   });
});
