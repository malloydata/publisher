// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { EntityField } from "../../client";
import { joinAccess } from "./joinAccess";
import { modelFieldEntities } from "./packageEntities";

const field = (over: Partial<EntityField> & Pick<EntityField, "name">) =>
   ({
      source: "orders",
      kind: "dimension",
      code: "",
      annotations: [],
      table: {},
      ...over,
   }) as EntityField;

describe("modelFieldEntities", () => {
   it("reads the page's own model, in the viewer's shape", () => {
      const entities = modelFieldEntities(
         [
            {
               modelPath: "other.malloy",
               fields: [field({ name: "elsewhere" })],
            },
            {
               modelPath: "index.malloy",
               fields: [
                  field({
                     name: "status",
                     kind: "column",
                     code: "duckdb.table('orders.parquet')",
                     table: { connection: "duckdb", name: "orders.parquet" },
                  }),
                  field({
                     name: "customer",
                     kind: "join",
                     code: "join_one: customer is customers on customer_id = customer.id",
                     join: {
                        sourceName: "customers",
                        sourcePath: "customers.malloy",
                        nested: false,
                     },
                  }),
                  field({
                     name: "inline",
                     kind: "join",
                     join: { nested: true },
                  }),
               ],
            },
         ],
         "index.malloy",
      );
      expect(entities).toEqual([
         {
            name: "status",
            source: "orders",
            fieldType: "column",
            code: "duckdb.table('orders.parquet')",
            table: {
               connectionName: "duckdb",
               catalogName: undefined,
               schemaName: undefined,
               tableName: "orders.parquet",
            },
            joinTarget: undefined,
         },
         {
            name: "customer",
            source: "orders",
            fieldType: "join",
            code: "join_one: customer is customers on customer_id = customer.id",
            table: undefined,
            joinTarget: {
               modelPath: "customers.malloy",
               sourceName: "customers",
            },
         },
         // A join whose source exists only inside it has no page to open.
         {
            name: "inline",
            source: "orders",
            fieldType: "join",
            code: undefined,
            table: undefined,
            joinTarget: undefined,
         },
      ]);
   });

   it("has none for a model it doesn't list or one that failed to compile", () => {
      const failed = [{ modelPath: "index.malloy", error: "boom", fields: [] }];
      expect(modelFieldEntities(failed, "index.malloy")).toBeUndefined();
      expect(modelFieldEntities([], "index.malloy")).toBeUndefined();
   });

   it("reads a join whose target the server does not tell, without a link or a guess", () => {
      const [join, reached] = modelFieldEntities(
         [
            {
               modelPath: "index.malloy",
               fields: [
                  field({
                     name: "buyer",
                     kind: "join",
                     join: { nested: false, relationship: "one" },
                  }),
                  field({ name: "buyer.region", dataType: "string" }),
               ],
            },
         ],
         "index.malloy",
      );
      expect(join.code).toBeUndefined();
      expect(join.joinTarget).toBeUndefined();
      expect(joinAccess(join.joinTarget, new Map())).toEqual({
         kind: "unknown",
      });
      expect(reached).toMatchObject({ name: "buyer.region", source: "orders" });
      expect(reached.code).toBeUndefined();
      expect(reached.table).toBeUndefined();
   });
});
