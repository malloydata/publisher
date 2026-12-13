// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a stored or supplied contract must say to be read (decodeContract,
// docs/inputs.md, §2): every declared column renders as a type the check
// file can declare, one entry per input, and each input's origin matches
// its kind.
import { describe, expect, it } from "bun:test";
import { ContractUnreadableError, decodeContract } from "./contract";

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
