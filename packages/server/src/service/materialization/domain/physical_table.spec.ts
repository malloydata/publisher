// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   entryDestination,
   entryTable,
   recordedTableKey,
   referencedTableKey,
   schemaTableKey,
} from "./physical_table";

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

describe("entryDestination", () => {
   it("reads destination over the earlier field when an entry carries both", () => {
      expect(
         entryDestination({
            destination: "lake",
            storageDestinationName: "old",
         }),
      ).toBe("lake");
   });
});

describe("referencedTableKey", () => {
   it("case-folds an extract entry that names only its destination", () => {
      expect(
         referencedTableKey({
            connectionName: "pg",
            destination: "lake",
            physicalTableName: "Orders__X0123__G1",
         }),
      ).toBe(
         referencedTableKey({
            connectionName: "pg",
            destination: "lake",
            physicalTableName: "orders__x0123__g1",
         }),
      );
   });
   it("keeps a database entry's name exactly as written", () => {
      expect(
         referencedTableKey({ connectionName: "pg", physicalTableName: "T" }),
      ).not.toBe(
         referencedTableKey({ connectionName: "pg", physicalTableName: "t" }),
      );
   });
});

describe("schemaTableKey", () => {
   it("is one key for a schema's table, however quoted, cased or catalogued", () => {
      for (const name of ['"Shop"."Orders"', "lake.shop.orders"]) {
         expect(schemaTableKey(name)).toBe(schemaTableKey("shop.orders"));
      }
   });

   it("tells a bare name, or one in another schema, from it", () => {
      for (const name of ["orders", "main.orders"]) {
         expect(schemaTableKey(name)).not.toBe(schemaTableKey("shop.orders"));
      }
   });
});

describe("recordedTableKey", () => {
   it("is one key for an extract entry by either destination field", () => {
      expect(
         recordedTableKey({
            connectionName: "pg",
            destination: "lake",
            physicalTableName: "t__x0123__g1",
         }),
      ).toBe(
         recordedTableKey({
            connectionName: "pg",
            storageDestinationName: "lake",
            physicalTableName: "t__x0123__g1",
         }),
      );
   });
});
