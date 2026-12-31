// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { contractRowGuard } from "./contract_row_guard";

const ROW = {
   contentHash: "content",
   contract: "contract",
   contractLocation: "/roots/contract.json",
};

describe("contractRowGuard", () => {
   it("moves with each of its parts, and tells null from an empty string", () => {
      const rows = [
         ROW,
         ...(["contentHash", "contract", "contractLocation"] as const).flatMap(
            (part) => [
               { ...ROW, [part]: "other" },
               { ...ROW, [part]: "" },
               { ...ROW, [part]: null },
            ],
         ),
      ];
      expect(new Set(rows.map(contractRowGuard)).size).toBe(rows.length);
   });

   it("keeps its value: stores hold it", () => {
      expect(contractRowGuard(ROW)).toBe(
         "8a3c16061861b077cc02478d549c782bddb624d99798040f9a13e55d05e0492d",
      );
   });
});
