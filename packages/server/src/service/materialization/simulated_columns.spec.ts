// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns a simulated build predicts, from the build's own stored-type
 * rules, and the contract and observed columns made from that one
 * prediction: a simulated table is held to exactly what its contract
 * records.
 */

import { describe, expect, it } from "bun:test";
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

describe("a database table's predicted columns", () => {
   it("are the output as the warehouse would hold it, its native types named", () => {
      const columns = predictStoredColumns({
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

   it("name a database column as a Postgres catalog read names it", () => {
      const collations = predictedCollations({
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
      const collations = predictedCollations({ columns });
      expect(collations.byColumn.get("region")).toBeNull();
   });
});

const COMPATIBLE = { ok: true } as const;

describe("the contract and observed columns of one prediction", () => {
   it("agree, so the bind holds the table to what its contract records", () => {
      const columns = predictStoredColumns({
         dialect: "postgres",
         fields: FIELDS,
         declared: DECLARED,
      });
      const collations = predictedCollations({
         columns,
         live: new Map([["region", "binary"]]),
      });
      const contract = simulatedContract({
         sourceDialect: "postgres",
         columns,
         collations,
         producer: "test",
      });
      expect(parseContract(contract)?.columns.length).toBe(columns.length);
      const observed = predictedObservedColumns({
         sourceDialect: "postgres",
         columns,
         collations,
      });
      if ("unread" in observed) throw new Error("unread");
      expect(compatible(contract, observed)).toEqual(COMPATIBLE);
   });
});

describe("a contract over reads that did not answer", () => {
   const columns = predictStoredColumns({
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
   const collations = predictedCollations({ columns });

   it("records a string whose collation read failed as unread, never a read none", () => {
      const contract = simulatedContract({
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
