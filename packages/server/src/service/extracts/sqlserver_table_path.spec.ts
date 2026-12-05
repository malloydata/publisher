// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { sqlserverTableParts } from "./sqlserver_table_path";

describe("sqlserverTableParts", () => {
   it("reads bracketed and quoted parts whole", () => {
      expect(sqlserverTableParts("sales.dbo.orders")).toEqual([
         "sales",
         "dbo",
         "orders",
      ]);
      expect(sqlserverTableParts("[my.db].dbo.orders")).toEqual([
         "my.db",
         "dbo",
         "orders",
      ]);
      expect(sqlserverTableParts('"my.db".[a]]b].t')).toEqual([
         "my.db",
         "a]b",
         "t",
      ]);
      expect(sqlserverTableParts("[a.b].t")).toEqual(["a.b", "t"]);
   });

   it("reads no part of a path the dialect refuses", () => {
      expect(sqlserverTableParts("sales..orders")).toBeUndefined();
      expect(sqlserverTableParts("[sales.dbo.orders")).toBeUndefined();
   });
});
