// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type {
   ContractColumn,
   InputContract,
   VersionContract,
} from "./contract";
import { inputTypeChanges } from "./input_type_changes";

const contract = (...inputs: Partial<InputContract>[]): VersionContract => ({
   formatVersion: 1,
   capturedAt: "2026-12-30T00:00:00.000Z",
   inputs: inputs.map((input) => ({
      connectionName: "warehouse",
      handle: "orders",
      kind: "table",
      origin: "inferred",
      columns: [],
      ...input,
   })),
});
const table = (...columns: ContractColumn[]) => contract({ columns });
const integer = {
   name: "id",
   type: "number",
   numberKind: "integer",
   nativeType: "INTEGER",
} as const;
const messages = (now: VersionContract, before: VersionContract) =>
   inputTypeChanges(now, before, "1.0.0").map(({ message }) => message);

describe("a column's type beside the version before", () => {
   it("is a change for each kind of it", () => {
      const { nativeType: _, ...untyped } = integer;
      const kinds: [string, ContractColumn, ContractColumn, string][] = [
         [
            "another type",
            integer,
            { name: "id", type: "string", nativeType: "VARCHAR" },
            '"id" (INTEGER, now VARCHAR)',
         ],
         [
            "a wider one",
            integer,
            { ...integer, numberKind: "bigint", nativeType: "BIGINT" },
            '"id" (INTEGER, now BIGINT)',
         ],
         [
            "a narrower one",
            { ...integer, nativeType: "DECIMAL(18,2)" },
            { ...integer, nativeType: "DECIMAL(10,2)" },
            '"id" (DECIMAL(18,2), now DECIMAL(10,2))',
         ],
         [
            "one whose text is no type name",
            { name: "id", type: "sql native", nativeText: "a b!" },
            { name: "id", type: "sql native", nativeText: "a c!" },
            '"id" (a b!, now a c!)',
         ],
         [
            "Malloy's alone",
            untyped,
            { name: "id", type: "string" },
            '"id" (integer, now string)',
         ],
         [
            "Malloy's number kind alone",
            untyped,
            { ...untyped, numberKind: "float" },
            '"id" (integer, now float)',
         ],
         [
            "one that a contract has no database's type of",
            untyped,
            { name: "id", type: "string", nativeType: "VARCHAR" },
            '"id" (integer, now string)',
         ],
      ];
      for (const [kind, before, now, said] of kinds) {
         expect([kind, messages(table(now), table(before))]).toEqual([
            kind,
            [
               `Table "orders" on connection "warehouse" has columns of another type than in version 1.0.0, the one published before this: ${said}. Check what this version computes from them.`,
            ],
         ]);
      }
   });

   it("is a change where a record's member has another, with no database's type to say it", () => {
      const record = (member: string) =>
         contract({
            columns: [{ name: "address", type: "record" }],
            schema: {
               fields: [
                  {
                     name: "address",
                     type: "record",
                     fields: [{ name: "zip", type: member }],
                  },
               ],
            },
         });
      expect(messages(record("string"), record("string"))).toEqual([]);
      expect(messages(record("number"), record("string"))[0]).toContain(
         '"address" (record, now another record)',
      );
   });

   it("is none for the same type, however it is spelled or read", () => {
      for (const now of [
         integer,
         { ...integer, nativeType: "integer" },
         // Another release of Malloy may read one type otherwise.
         { ...integer, numberKind: "bigint" as const },
         { ...integer, name: "ID" },
         { name: "id", type: "number", numberKind: "integer" as const },
      ]) {
         expect(messages(table(now), table(integer))).toEqual([]);
      }
   });

   it("is none for a column, or an input, that only one version reads", () => {
      const other = { name: "note", type: "string", nativeType: "VARCHAR" };
      expect(messages(table(integer, other), table(integer))).toEqual([]);
      expect(messages(table(integer), table(integer, other))).toEqual([]);
      const text = { ...integer, nativeType: "VARCHAR" };
      for (const elsewhere of [
         { handle: "customers" },
         { connectionName: "lake" },
         { kind: "virtual" as const },
      ]) {
         expect(
            messages(
               contract({ columns: [text], ...elsewhere }),
               table(integer),
            ),
         ).toEqual([]);
      }
   });

   it("is none for columns that share a name, which no query can read", () => {
      const text = { ...integer, nativeType: "VARCHAR" };
      expect(messages(table(integer, text), table(text, integer))).toEqual([]);
   });
});

describe("the warning", () => {
   it("is one for each input, and says what it is about", () => {
      const both = (nativeType: string) =>
         contract(
            { columns: [{ ...integer, nativeType }] },
            {
               kind: "sql",
               handle: "sql:abc",
               selectStr: "SELECT secret_word",
               columns: [{ ...integer, nativeType }],
            },
         );
      const warnings = inputTypeChanges(
         both("BIGINT"),
         both("INTEGER"),
         "1.0.0",
      );
      expect(
         warnings.map(({ code, severity, subject }) => [
            code,
            severity,
            subject,
         ]),
      ).toEqual([
         ["load-input-type-changed", "warn", "orders"],
         ["load-input-type-changed", "warn", "sql:"],
      ]);
      expect(warnings[1].message).toStartWith(
         'An SQL text on connection "warehouse" has columns',
      );
      expect(JSON.stringify(warnings)).not.toContain("secret_word");
   });

   it("masks a credential in a table's path", () => {
      const at = (nativeType: string) =>
         contract({
            handle: "https://store.example/orders.parquet?sig=abcdef123456",
            columns: [{ ...integer, nativeType }],
         });
      const [warning] = inputTypeChanges(at("BIGINT"), at("INTEGER"), "1.0.0");
      expect(JSON.stringify(warning)).not.toContain("abcdef123456");
   });

   it("names ten columns and counts the rest", () => {
      const wide = (nativeType: string) =>
         table(
            ...Array.from({ length: 12 }, (_, i) => ({
               ...integer,
               name: `c${i}`,
               nativeType,
            })),
         );
      const [message] = messages(wide("BIGINT"), wide("INTEGER"));
      expect(message).toContain('"c9" (INTEGER, now BIGINT) and 2 more.');
      expect(message).not.toContain("c10");
   });
});
