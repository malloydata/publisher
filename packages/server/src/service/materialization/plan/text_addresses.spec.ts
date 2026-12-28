// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { storedTextKey } from "../../address/stored_address";
import { testFileURL } from "../../../test_helpers/test_file_url";
import type { TablePlan } from "../domain/table_plans";
import type { UpstreamSchemaReading } from "../domain/upstream_schemas";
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

   it("tells a definition's missing text before a connection that did not resolve, and that before the rest", () => {
      const nowhere = { ...INPUTS, identities: {} };
      const reasonOf = (addressReads: typeof READS, inputs = nowhere) =>
         textAddressesOf({ tables: TABLES, addressReads }, inputs)[ID];
      const noTexts = {
         ...nowhere,
         port: { ...INPUTS.port, texts: new Map() },
      };
      expect(reasonOf(READS, noTexts)).toEqual({
         untextable: "its declaration's text was not read",
      });
      for (const reads of [READS, {}]) {
         expect(reasonOf(reads)).toEqual({
            untextable: "connection duckdb did not resolve",
         });
      }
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

   it("gives no address to a table that nobody read, but for a package's file", () => {
      const at = (inputs: typeof INPUTS) =>
         textAddressesOf(
            { tables: TABLES, addressReads: READS, upstreamSchemas: {} },
            inputs,
         )[ID];
      const none = {
         untextable:
            'the columns of "o" on connection duckdb, which its build reads, could not be read',
      };
      expect(at(INPUTS)).toEqual(none);
      // Nobody asks for it in a version published before 0.31.0.
      const keepsUntyped = { ...INPUTS.port, keepsUntyped: true as const };
      expect(at({ ...INPUTS, port: keepsUntyped })).toMatch(/^[0-9a-f]{64}$/);
      const file = [{ path: "o", hash: "h" }] as never;
      const packageFiles = new Map([[JSON.stringify(["duckdb", "o"]), file]]);
      expect(at({ ...INPUTS, packageFiles })).toMatch(/^[0-9a-f]{64}$/);
   });

   it("gives no address to a table that reads a column the catalog hides", () => {
      const key = JSON.stringify(["duckdb", "o"]);
      const at = (
         columns: string[] | "all",
         reading: { dialect?: string } = {},
         tableColumns?: Record<number, string[]>,
      ) =>
         textAddressesOf(
            {
               tables: TABLES,
               addressReads: {
                  [ID]: {
                     ...READS[ID],
                     reads: [{ ...READS[ID].reads[0], columns }],
                     ...(tableColumns ? { tableColumns } : {}),
                  },
               },
               upstreamSchemas: {
                  [key]: {
                     columns: [{ name: "id", nativeType: "INTEGER" }],
                     ...reading,
                  },
               },
            },
            INPUTS,
         )[ID];
      const address = /^[0-9a-f]{64}$/;
      const none = {
         untextable:
            'the type of column h of "o" on connection duckdb is not in the database\'s catalog, so a change of it would go unseen. Let the login see every column there, or read a table that the database lists, and publish again',
      };
      expect(at(["id"])).toMatch(address);
      expect(at(["h", "id"])).toEqual(none);
      expect(at("all", {}, { 0: ["h", "id"] })).toEqual(none);
      expect(at("all", {}, { 0: ["id"] })).toMatch(address);
      // One that Malloy adds of its own accord is in no catalog.
      expect(at(["_TABLE_SUFFIX", "id"], { dialect: "standardsql" })).toMatch(
         address,
      );
   });

   it("keeps the address 0.30.0 gave, for a version published before 0.31.0", () => {
      const at = (
         handle: string,
         columns: string[] | "all",
         reading: UpstreamSchemaReading,
      ) =>
         textAddressesOf(
            {
               tables: TABLES,
               addressReads: {
                  [ID]: {
                     ...READS[ID],
                     reads: [{ ...READS[ID].reads[0], handle, columns }],
                     tableColumns: { 0: ["h", "id"] },
                  },
               },
               upstreamSchemas: {
                  [JSON.stringify(["duckdb", handle])]: reading,
               },
            },
            { ...INPUTS, port: { ...INPUTS.port, keepsUntyped: true } },
         )[ID];
      // Each address below is what release 0.30.0's own code answered.
      const gone = { unread: "not_found" } as const;
      expect(at("p.d.events_*", ["id"], gone)).toBe(
         "726e84fe859ce9e403dbbfa528ecc2ccb1ca866a8d91d4c2769f043f2ca29d07",
      );
      expect(at("gone", "all", gone)).toBe(
         "ae48dd34e6e53ca599353fa38e1886a8ccd6426ab27e4a2d36e0c9172fbda33c",
      );
      const hides = { columns: [{ name: "id", nativeType: "INTEGER" }] };
      for (const columns of [["h", "id"], "all"] as const) {
         expect(at("o", columns as string[] | "all", hides)).toBe(
            "5f916c8ee53b66d0665ba0bb28c2c014714a37e08f12a921c0f612aa2007f414",
         );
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

   for (const unread of ["not_found", "ambiguous", "unparseable"] as const) {
      it(`gives no address to a table whose columns read ${unread}, but for a package's file`, () => {
         const at = (
            handle: string,
            columns: string[] | "all",
            inputs: typeof INPUTS = INPUTS,
         ) =>
            textAddressesOf(
               {
                  tables: TABLES,
                  addressReads: {
                     [ID]: {
                        ...READS[ID],
                        reads: [{ ...READS[ID].reads[0], handle, columns }],
                     },
                  },
                  upstreamSchemas: {
                     [JSON.stringify(["duckdb", handle])]: { unread },
                  },
               },
               inputs,
            )[ID];
         const none = (table: string) => ({
            untextable: `no database gives the column types of "${table}" on connection duckdb, so a change of one would go unseen. Read the table by its full name, with its schema, through a connection to the database itself, or read a table that the database lists, and publish again`,
         });
         expect(at("p.d.events_*", ["id"])).toEqual(none("p.d.events_*"));
         expect(at("p.d.events_*", "all")).toEqual(none("p.d.events_*"));
         // A bare count reads no column, whose type could change.
         expect(at("p.d.events_*", [])).toMatch(/^[0-9a-f]{64}$/);
         expect(at("https://h/f.csv", ["id"])).toEqual(none("https://h/f.csv"));
         expect(
            JSON.stringify(at("https://h/f.csv?X-Amz-Signature=SEAL", "all")),
         ).not.toContain("SEAL");
         // Its address holds the file itself, and is what it was before.
         const file = (inputs: object) =>
            at("data/o.csv", "all", {
               ...INPUTS,
               packageFiles: new Map([
                  [
                     JSON.stringify(["duckdb", "data/o.csv"]),
                     [{ path: "data/o.csv", sha256: "ab" }],
                  ],
               ]),
               ...inputs,
            });
         expect(file({})).toMatch(/^[0-9a-f]{64}$/);
         expect(file({ packageFiles: new Map() })).toEqual(none("data/o.csv"));
      });
   }
});
