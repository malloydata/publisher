// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { entryTable } from "./physical_table";

describe("entryTable", () => {
   it("places an extract entry in its destination, by either field name", () => {
      for (const named of [
         { destination: "lake" },
         { storageDestinationName: "lake" },
      ]) {
         expect(
            entryTable({
               connectionName: "pg",
               physicalTableName: "t",
               ...named,
            }).place,
         ).toEqual({ kind: "destination", name: "lake" });
      }
   });
   it("places a database entry on its connection", () => {
      expect(
         entryTable({ connectionName: "pg", physicalTableName: "t" }).place,
      ).toEqual({ kind: "connection", name: "pg" });
   });
});
