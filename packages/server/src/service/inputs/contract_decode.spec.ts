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
   dialectsOf,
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

/** A table on `lake`, which is a database of the kind `dialect`. */
const tableIn = (dialect: string, handle: string) => {
   const input = table(handle);
   return { ...input, schema: { ...input.schema, dialect } };
};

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
         /names an input twice/,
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

describe("the kind of database of a connection", () => {
   const listing = (connections: unknown, ...inputs: unknown[]) => ({
      ...contract(...inputs),
      connections,
   });
   const lake = (dialect: string) => ({ name: "lake", dialect });

   it("is one, whichever input comes last", () => {
      const [a, b] = [tableIn("snowflake", "a"), tableIn("postgres", "b")];
      const saying = (first: string, second: string) =>
         `The contract is unreadable: it gives connection "lake" two kinds of database, ${first} and ${second}`;
      expect(() => decodeContractInputs(contract(a, b))).toThrow(
         saying("snowflake", "postgres"),
      );
      expect(() => decodeContractInputs(contract(b, a))).toThrow(
         saying("postgres", "snowflake"),
      );
      expect(() => decodeContractInputs(contract(a, b))).toThrow(
         ContractUnreadableError,
      );
   });

   it("is said with no more of a long name than its start", () => {
      const name = "l".repeat(4_000);
      const [a, b] = ["snowflake", "postgres"].map((dialect) => ({
         name,
         dialect,
      }));
      expect(() => decodeContractInputs(listing([a, b]))).toThrow(
         new RegExp(`connection "l{200}…" two kinds of database`),
      );
   });

   it("is the same in the list and in the inputs", () => {
      const input = tableIn("snowflake", "a");
      expect(() =>
         decodeContractInputs(listing([lake("postgres")], input)),
      ).toThrow("two kinds of database, postgres and snowflake");
      const { contract: kept } = decodeContractInputs(
         listing([lake("snowflake"), { name: "wh", dialect: "duckdb" }], input),
      );
      expect(dialectsOf(kept)).toEqual(
         new Map([
            ["lake", "snowflake"],
            ["wh", "duckdb"],
         ]),
      );
   });

   it("is read from the inputs of a contract that has no list", () => {
      const { contract: kept } = decodeContractInputs(
         contract(tableIn("snowflake", "a"), virtual([])),
      );
      expect(kept).not.toHaveProperty("connections");
      expect(dialectsOf(kept)).toEqual(new Map([["lake", "snowflake"]]));
   });

   it("refuses a list in another form, and quotes no text of it that is no name", () => {
      for (const connections of [
         "lake",
         [null],
         [{ name: "lake" }],
         [{ name: "", dialect: "duckdb" }],
         [{ name: "lake", dialect: "duck db\nforged" }],
      ]) {
         expect(() =>
            decodeContractInputs(listing(connections, table("a"))),
         ).toThrow(
            "The contract is unreadable: connections is not a list of names and dialects",
         );
      }
      // An input's dialect is any text.
      let said = "";
      try {
         decodeContractInputs(
            contract(tableIn("a\nforged", "a"), tableIn("postgres", "b")),
         );
      } catch (error) {
         said = (error as Error).message;
      }
      expect(said).toBe(
         'The contract is unreadable: it gives connection "lake" two kinds of database',
      );
   });
});
