// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { parseContract } from "../materialization/domain/column_contract";
import { contractDigest } from "./contract_digest";

const one = {
   v: 1,
   dialect: "duckdb",
   columns: [
      {
         name: "name",
         nativeType: "VARCHAR",
         collation: "binary",
         compare: "exact",
         gateExact: true,
      },
   ],
};

describe("contractDigest", () => {
   it("is stable under key order, case and spacing of the native type, and extra keys", () => {
      const a = parseContract(one)!;
      const b = parseContract({
         producer: "x",
         columns: [
            {
               gateExact: false,
               compare: "none",
               collation: "binary",
               nativeType: " varchar ",
               name: "name",
            },
         ],
         dialect: "postgres",
         v: 1,
      })!;
      expect(contractDigest(a)).toBe(contractDigest(b));
   });

   it("moves with a column's type or collation", () => {
      const a = parseContract(one)!;
      const retyped = parseContract({
         ...one,
         columns: [{ ...one.columns[0], nativeType: "INTEGER" }],
      })!;
      const recollated = parseContract({
         ...one,
         columns: [{ ...one.columns[0], collation: "nocase" }],
      })!;
      expect(contractDigest(retyped)).not.toBe(contractDigest(a));
      expect(contractDigest(recollated)).not.toBe(contractDigest(a));
   });

   it("spells each type by addressSpelling/1: a respelled type moves no digest", () => {
      const typed = (nativeType: string) =>
         parseContract({
            ...one,
            columns: [{ ...one.columns[0], nativeType }],
         })!;
      expect(contractDigest(typed("timestamp with time zone"))).toBe(
         contractDigest(typed("TIMESTAMPTZ")),
      );
      expect(contractDigest(typed("TIMESTAMP"))).not.toBe(
         contractDigest(typed("TIMESTAMPTZ")),
      );
   });

   it("is the digest of each column under addressSpelling/1, pinned", () => {
      // Moved once, at 0.28.0, for a contract holding a type the synonyms
      // respell (DuckDB's INT8 is BIGINT); one spelled the canonical way
      // kept its value. Moving it again makes every recorded builtFrom
      // digest disagree with its upstream's.
      const typed = (nativeType: string) =>
         parseContract({
            ...one,
            columns: [{ ...one.columns[0], nativeType }],
         })!;
      expect(contractDigest(parseContract(one)!)).toBe(
         "3736c0fc2b49b1396fc3824f0b513be0",
      );
      expect(contractDigest(typed("INT8"))).toBe(
         "6d1a9fe52e9b14aba046412fb50e867c",
      );
      expect(contractDigest(typed("BIGINT"))).toBe(
         "6d1a9fe52e9b14aba046412fb50e867c",
      );
   });
});
