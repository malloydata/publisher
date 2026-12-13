// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a stored or supplied contract must say to be read (decodeContract,
// docs/inputs.md, §2): every declared column renders as a type the check
// file can declare, one entry per input, and each input's origin matches
// its kind.
import { describe, expect, it } from "bun:test";
import { ContractUnreadableError, decodeContract } from "./contract";

const table = (handle: string, origin = "inferred") => ({
   connectionName: "lake",
   handle,
   kind: "table",
   origin,
   columns: [{ name: "id", type: "number" }],
   schema: {
      type: "table",
      name: handle,
      dialect: "duckdb",
      connection: "lake",
      tablePath: handle,
      fields: [{ name: "id", type: "number" }],
   },
});

const virtual = (fields: unknown[], origin = "declared") => ({
   connectionName: "lake",
   handle: "v",
   kind: "virtual",
   origin,
   columns: [],
   schema: { fields },
});

const contract = (...inputs: unknown[]) => ({
   formatVersion: 1,
   capturedAt: "2026-01-01T00:00:00.000Z",
   inputs,
});

describe("a declared input's columns", () => {
   it("must each render as a type the check file can declare", () => {
      expect(() =>
         decodeContract(contract(virtual([{ name: "id", type: "number" }]))),
      ).not.toThrow();
      expect(() =>
         decodeContract(
            contract(
               virtual([
                  { name: "id", type: "number" },
                  { name: "payload", type: "json" },
               ]),
            ),
         ),
      ).toThrow(/payload/);
      expect(() =>
         decodeContract(contract(virtual([{ name: "p", type: "json" }]))),
      ).toThrow(ContractUnreadableError);
   });
});

describe("a contract's inputs", () => {
   it("name each input once", () => {
      expect(() =>
         decodeContract(contract(table("a"), table("b"))),
      ).not.toThrow();
      expect(() => decodeContract(contract(table("a"), table("a")))).toThrow(
         /names input a on lake twice/,
      );
   });
});

describe("an input's origin", () => {
   it("is declared for a virtual() handle and inferred for a table or .sql()", () => {
      expect(() =>
         decodeContract(
            contract(virtual([{ name: "id", type: "number" }], "inferred")),
         ),
      ).toThrow(/origin/);
      expect(() => decodeContract(contract(table("a", "declared")))).toThrow(
         /origin/,
      );
   });
});
