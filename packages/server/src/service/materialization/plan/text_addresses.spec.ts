// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { storedTextKey } from "../../address/stored_address";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { decodeContract } from "../../inputs/contract";
import type { TablePlan } from "../domain/table_plans";
import type { UpstreamSchemaReadings } from "../domain/upstream_schemas";
import { type AddressReads, textAddressesOf } from "./text_addresses";

const ID = `orders@${testFileURL("pkg/m.malloy")}`;

const TABLES = {
   [ID]: {
      kind: "persist",
      modelPath: "m.malloy",
      source: { sourceID: ID, name: "orders", connectionName: "duckdb" },
   } as unknown as TablePlan,
};

const INPUTS = {
   port: {
      environmentName: "env",
      packageName: "pkg",
      texts: new Map([
         [
            storedTextKey("m.malloy", "orders"),
            {
               kind: "source" as const,
               body: "is duckdb . table ( 'o' )",
               ancestors: [],
               aliases: [],
               givens: [],
               flags: [],
            },
         ],
      ]),
   },
   identities: { duckdb: '["storedIdentity/1"]' },
   packageFiles: new Map(),
};

const READS: Record<string, AddressReads> = {
   [ID]: {
      reads: [
         {
            connectionName: "duckdb",
            kind: "table",
            handle: "o",
            columns: ["id"],
         },
      ],
      sqlOutputs: {},
   },
};

describe("textAddressesOf", () => {
   it("addresses a table whose reads were recorded", () => {
      const out = textAddressesOf(
         { tables: TABLES, addressReads: READS },
         INPUTS,
      );
      expect(out[ID]).toMatch(/^[0-9a-f]{64}$/);
   });

   it("gives no address to a table whose .sql() read's output was not recorded", () => {
      const reads: Record<string, AddressReads> = {
         [ID]: {
            reads: [
               {
                  connectionName: "duckdb",
                  kind: "sql",
                  handle: "sql:q",
                  columns: "all",
               },
            ],
            sqlOutputs: {},
         },
      };
      expect(
         textAddressesOf({ tables: TABLES, addressReads: reads }, INPUTS)[ID],
      ).toEqual({
         untextable: "the output of its read sql:q was not recorded",
      });
   });

   it("gives no address to a table whose reads were not recorded", () => {
      expect(textAddressesOf({ tables: TABLES }, INPUTS)[ID]).toEqual({
         untextable: "what its build reads was not read",
      });
      expect(
         textAddressesOf({ tables: TABLES, addressReads: {} }, INPUTS)[ID],
      ).toEqual({ untextable: "what its build reads was not read" });
   });

   it("gives no address to a table that reads a virtual() source", () => {
      const reads: Record<string, AddressReads> = {
         [ID]: {
            reads: [
               ...READS[ID].reads,
               {
                  connectionName: "duckdb",
                  kind: "virtual",
                  handle: "v1",
                  columns: "all",
               },
            ],
            sqlOutputs: {},
         },
      };
      expect(
         textAddressesOf({ tables: TABLES, addressReads: reads }, INPUTS)[ID],
      ).toEqual({
         untextable:
            "it reads virtual() source v1 on connection duckdb, which cannot be keyed",
      });
   });

   it("gives no address to a table whose upstream catalog read failed, never one folded over the failure", () => {
      const key = JSON.stringify(["duckdb", "o"]);
      for (const unread of [
         "connection_failed",
         "timed_out",
         "catalog_query_failed",
         "not_read",
      ] as const) {
         expect(
            textAddressesOf(
               {
                  tables: TABLES,
                  addressReads: READS,
                  upstreamSchemas: { [key]: { unread } },
               },
               INPUTS,
            )[ID],
         ).toEqual({
            untextable:
               'the columns of "o" on connection duckdb, which its build reads, could not be read',
         });
      }
   });

   it("gives no address to a table that reads a column the catalog hides", () => {
      const key = JSON.stringify(["duckdb", "o"]);
      const contract = {
         formatVersion: 1,
         capturedAt: "",
         inputs: [],
         upstreamSchemas: {
            [key]: {
               columns: [{ name: "id", nativeType: "INTEGER" }],
               unlisted: ["h"],
            },
         },
      };
      // As captured, and after the contract went through its text.
      for (const { upstreamSchemas } of [
         contract,
         decodeContract(JSON.parse(JSON.stringify(contract))),
      ] as { upstreamSchemas: UpstreamSchemaReadings }[]) {
         const at = (columns: string[] | "all") =>
            textAddressesOf(
               {
                  tables: TABLES,
                  addressReads: {
                     [ID]: {
                        ...READS[ID],
                        reads: [{ ...READS[ID].reads[0], columns }],
                     },
                  },
                  upstreamSchemas,
               },
               INPUTS,
            )[ID];
         expect(at(["id"])).toMatch(/^[0-9a-f]{64}$/);
         for (const reads of [["id", "h"], "all"] as const) {
            expect(at(reads as string[] | "all")).toEqual({
               untextable:
                  'the type of column h of "o" on connection duckdb, which its build reads, is not in the database\'s catalog',
            });
         }
      }
   });

   it("names no signature of a link whose column the catalog hides", () => {
      const handle = "https://h/f.csv?X-Amz-Signature=SEAL";
      const out = textAddressesOf(
         {
            tables: TABLES,
            addressReads: {
               [ID]: {
                  ...READS[ID],
                  reads: [{ ...READS[ID].reads[0], handle }],
               },
            },
            upstreamSchemas: {
               [JSON.stringify(["duckdb", handle])]: {
                  columns: [],
                  unlisted: ["id"],
               },
            },
         },
         INPUTS,
      )[ID];
      expect(out).toMatchObject({
         untextable: expect.stringContaining("the type of column id of"),
      });
      expect(JSON.stringify(out)).not.toContain("SEAL");
   });

   it("addresses a table whose upstream the catalog holds no columns for, by that answer", () => {
      const key = JSON.stringify(["duckdb", "o"]);
      const at = (upstreamSchemas: object) =>
         textAddressesOf(
            {
               tables: TABLES,
               addressReads: READS,
               upstreamSchemas: upstreamSchemas as never,
            },
            INPUTS,
         )[ID];
      const notFound = at({ [key]: { unread: "not_found" } });
      expect(notFound).toMatch(/^[0-9a-f]{64}$/);
      expect(notFound).not.toBe(
         at({ [key]: { columns: [{ name: "id", nativeType: "INTEGER" }] } }),
      );
   });
});
