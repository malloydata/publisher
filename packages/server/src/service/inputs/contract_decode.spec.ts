// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a stored or supplied contract must say to be read (decodeContract,
// docs/inputs.md, §2): every declared column renders as a type the check
// file can declare, one entry per input, and each input's origin matches
// its kind.
import { describe, expect, it } from "bun:test";
import {
   ContractFormatNewerError,
   ContractUnreadableError,
   decodeContract,
   decodeContractInputs,
   TypeNames,
} from "./contract";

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

describe("a contract's type names", () => {
   it("are unique, and found without searching every used suffix again", () => {
      let lookups = 0;
      const taken = new (class extends Set<string> {
         override has(value: string): boolean {
            lookups++;
            return super.has(value);
         }
      })();
      const names = new TypeNames(taken);
      const n = 2_000;
      const given = Array.from({ length: n }, (_, i) =>
         names.nameFor(i % 2 === 0 ? "a.b" : "a-b"),
      );
      expect(new Set(given).size).toBe(n);
      expect(given.slice(0, 3)).toEqual([
         "a_b_contract",
         "a_b_contract_2",
         "a_b_contract_3",
      ]);
      // One lookup a name: no rescan from the first suffix.
      expect(lookups).toBeLessThanOrEqual(2 * n);
   });
});

describe("a contract decoded input by input", () => {
   it("keeps the inputs it reads and names each it leaves out", () => {
      const bad = { ...table("b"), kind: "a-later-kind" };
      const { contract: kept, skipped } = decodeContractInputs(
         contract(table("a"), bad, table("c")),
      );
      expect(kept.inputs.map((i) => i.handle)).toEqual(["a", "c"]);
      expect(skipped).toEqual([
         {
            index: 1,
            handle: "b",
            connectionName: "lake",
            why: "inputs[1].kind is not a known kind",
         },
      ]);
      // The strict form, for a contract this release wrote, refuses it.
      expect(() => decodeContract(contract(table("a"), bad))).toThrow(
         ContractUnreadableError,
      );
   });

   it("leaves out every entry of an input named twice", () => {
      const { contract: kept, skipped } = decodeContractInputs(
         contract(table("a"), table("b"), table("a")),
      );
      expect(kept.inputs.map((i) => i.handle)).toEqual(["b"]);
      expect(skipped.map((s) => s.index)).toEqual([0, 2]);
   });

   it("leaves out an input named twice when one entry is malformed: neither is its one baseline", () => {
      const malformed = { ...table("a"), columns: "not a list" };
      const { contract: kept, skipped } = decodeContractInputs(
         contract(table("a"), table("b"), malformed),
      );
      expect(kept.inputs.map((i) => i.handle)).toEqual(["b"]);
      expect(skipped.map((s) => s.index)).toEqual([0, 2]);
   });

   it("names a duplicate only by text that reads as a handle", () => {
      const x = table("x");
      const odd = {
         ...x,
         connectionName: "lake\nforged",
         schema: { ...x.schema, connection: "lake\nforged" },
      };
      const { skipped } = decodeContractInputs(contract(odd, odd));
      expect(skipped.map((s) => s.index)).toEqual([0, 1]);
      for (const s of skipped) {
         expect(s.connectionName).toBeUndefined();
         expect(s.why).not.toContain("\n");
         expect(s.why).not.toContain("forged");
      }
   });

   it("tells a later formatVersion from a document with none", () => {
      expect(() =>
         decodeContractInputs({ ...contract(table("a")), formatVersion: 2 }),
      ).toThrow(ContractFormatNewerError);
      for (const formatVersion of [0, 1.5, "1", undefined]) {
         let thrown: unknown;
         try {
            decodeContractInputs({ ...contract(table("a")), formatVersion });
         } catch (e) {
            thrown = e;
         }
         expect(thrown).toBeInstanceOf(ContractUnreadableError);
         expect(thrown).not.toBeInstanceOf(ContractFormatNewerError);
      }
   });
});
