// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns a simulated build predicts, from the build's own stored-type
 * rules, and the contract and observed columns made from that one
 * prediction: a simulated table is held to exactly what its contract
 * records.
 */

import { describe, expect, it } from "bun:test";
import { BINARY_COLLATION } from "./domain/collation";
import { compatible, parseContract } from "./domain/column_contract";
import {
   predictedCollations,
   predictedObservedColumns,
   predictStoredColumns,
   simulatedContract,
} from "./simulated_columns";

const FIELDS = [
   { name: "id", type: "number", numberType: "integer" },
   { name: "amount", type: "number", numberType: "float" },
   { name: "region", type: "string" },
   { name: "flag", type: "boolean" },
   { name: "day", type: "date" },
   { name: "at", type: "timestamp" },
   {
      name: "tags",
      type: "array",
      elementTypeDef: { type: "string" },
   },
];
const DECLARED = new Map(FIELDS.map((f) => [f.name, f.type]));

describe("a storage= table's predicted columns", () => {
   it("are the output as DuckDB stores it, cast as the build casts", () => {
      const columns = predictStoredColumns({
         tier: "storage",
         dialect: "postgres",
         fields: FIELDS,
         declared: DECLARED,
      });
      expect(columns.map((c) => [c.name, c.type])).toEqual([
         ["id", "BIGINT"],
         ["amount", "DOUBLE"],
         ["region", "VARCHAR"],
         ["flag", "BOOLEAN"],
         ["day", "DATE"],
         ["at", "TIMESTAMP"],
         ["tags", "VARCHAR[]"],
      ]);
      // Held in the destination: the native type is the stored one.
      for (const c of columns) expect(c.nativeType).toBe(c.type);
      expect(columns.find((c) => c.name === "region")?.isString).toBe(true);
   });

   it("stores a 64-bit integer read back as one as BIGINT", () => {
      const [wide] = predictStoredColumns({
         tier: "storage",
         dialect: "duckdb",
         fields: [{ name: "n", type: "number", numberType: "bigint" }],
         declared: new Map([["n", "number"]]),
      });
      expect(wide.type).toBe("BIGINT");
   });

   it("keeps a binary column the warehouse's own type, as the build keeps it", () => {
      const [blob] = predictStoredColumns({
         tier: "storage",
         dialect: "duckdb",
         fields: [{ name: "b", type: "sql native", rawType: "BLOB" }],
         declared: new Map([["b", "string"]]),
      });
      // No stored spelling: left out, as a capture leaves it.
      expect(blob).toBeUndefined();
   });
});

describe("a database table's predicted columns", () => {
   it("are the output as the warehouse would hold it, its native types named", () => {
      const columns = predictStoredColumns({
         tier: "database",
         dialect: "postgres",
         fields: [
            { name: "id", type: "number", numberType: "integer" },
            { name: "price", type: "number", rawType: "numeric(10,2)" },
            { name: "region", type: "string" },
         ],
         declared: new Map([
            ["id", "number"],
            ["price", "number"],
            ["region", "string"],
         ]),
      });
      expect(columns.map((c) => [c.name, c.nativeType])).toEqual([
         ["id", "integer"],
         ["price", "numeric(10,2)"],
         ["region", "varchar"],
      ]);
      expect(columns.find((c) => c.name === "price")?.type).toBe("DOUBLE");
   });
});

describe("predicted collations", () => {
   const columns = predictStoredColumns({
      tier: "database",
      dialect: "postgres",
      fields: [
         { name: "id", type: "number", numberType: "integer" },
         { name: "region", type: "string" },
      ],
      declared: new Map([
         ["id", "number"],
         ["region", "string"],
      ]),
   });

   it("are a destination's binary default on the storage tier", () => {
      expect(predictedCollations({ tier: "storage", columns })).toEqual({
         byColumn: new Map(),
         otherwise: BINARY_COLLATION,
         defaultCollation: BINARY_COLLATION,
      });
   });

   it("name a database column as a Postgres catalog read names it", () => {
      const collations = predictedCollations({
         tier: "database",
         columns,
         live: new Map([["region", "deterministic"]]),
         identities: new Map([["region", "db|c|en_US.utf8"]]),
      });
      expect(collations.byColumn.get("region")).toBe(
         "postgres:db|c|en_US.utf8",
      );
      expect(collations.byColumn.get("id")).toBeNull();
   });

   it("leave a string none read has no collation, which compares none", () => {
      const collations = predictedCollations({ tier: "database", columns });
      expect(collations.byColumn.get("region")).toBeNull();
   });
});

const COMPATIBLE = { ok: true } as const;

describe("the contract and observed columns of one prediction", () => {
   it("agree, so the bind holds the table to what its contract records", () => {
      for (const tier of ["storage", "database"] as const) {
         const columns = predictStoredColumns({
            tier,
            dialect: "postgres",
            fields: FIELDS,
            declared: DECLARED,
         });
         const collations = predictedCollations({
            tier,
            columns,
            live: new Map([["region", "binary"]]),
         });
         const contract = simulatedContract({
            tier,
            sourceDialect: "postgres",
            columns,
            collations,
            live: new Map([["region", "binary"]]),
            producer: "test",
         });
         expect(parseContract(contract)?.columns.length).toBe(columns.length);
         const observed = predictedObservedColumns({
            tier,
            sourceDialect: "postgres",
            columns,
            collations,
         });
         if ("unread" in observed) throw new Error("unread");
         expect(compatible(contract, observed)).toEqual(COMPATIBLE);
      }
   });
});

describe("a contract over reads that did not answer", () => {
   const columns = predictStoredColumns({
      tier: "database",
      dialect: "postgres",
      fields: [
         { name: "amount", type: "number", numberType: "float" },
         { name: "region", type: "string" },
      ],
      declared: new Map([
         ["amount", "number"],
         ["region", "string"],
      ]),
   });
   const collations = predictedCollations({ tier: "database", columns });

   it("records a string whose collation read failed as unread, never a read none", () => {
      const contract = simulatedContract({
         tier: "database",
         sourceDialect: "postgres",
         columns,
         collations,
         producer: "test",
         collationsUnread: new Set(["region"]),
      });
      const region = contract.columns.find((c) => c.name === "region");
      expect(region).toMatchObject({ compare: "none", compareFrom: "unread" });
   });

   it("never records a guessed native type gate-exact", () => {
      const contract = simulatedContract({
         tier: "database",
         sourceDialect: "postgres",
         columns,
         collations,
         producer: "test",
         typesGuessed: new Set(["amount"]),
      });
      expect(contract.columns.find((c) => c.name === "amount")?.gateExact).toBe(
         false,
      );
      expect(contract.columns.find((c) => c.name === "region")?.gateExact).toBe(
         true,
      );
   });
});
