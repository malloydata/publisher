// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { parseContract } from "./column_contract";
import { areReal, parseRealColumns, realInBoth } from "./real_tables";

describe("real columns", () => {
   const org = [{ connectionName: "w", table: "t", column: "org" }];
   const now = () => new Map([["t", ["org", "id"]]]);

   it("records what both reads of a build found, and that a table had none", () => {
      expect(
         realInBoth(
            ["t", "file.csv", "v"],
            new Map<string, string[] | "every">([
               ["t", ["org", "id"]],
               ["file.csv", "every"],
            ]),
            new Map<string, string[] | "every">([
               ["t", ["org"]],
               ["file.csv", "every"],
               ["v", ["org"]],
            ]),
         ),
      ).toEqual({ t: ["org"], "file.csv": "every", v: [] });
   });

   it("asks the database now, and each build that recorded the table", () => {
      expect(areReal(org, now, [])).toBe(true);
      expect(areReal(org, () => undefined, [])).toBe(false);
      expect(areReal(org, () => new Map(), [])).toBe(false);
      expect(areReal(org, now, [{ other: [] }, { t: ["org"] }])).toBe(true);
      expect(areReal(org, now, [{ t: ["org"] }, { t: [] }])).toBe(false);
   });

   it("comes back from a contract, and what is not well formed has none", () => {
      const realColumns = { t: ["org"], f: "every", v: [] };
      const contract = { v: 1, dialect: "duckdb", columns: [], realColumns };
      expect(parseContract(JSON.stringify(contract))?.realColumns).toEqual({
         t: ["org"],
         f: "every",
         v: [],
      });
      expect(parseRealColumns({ t: 3, u: [1, "a"] })).toEqual({
         t: [],
         u: ["a"],
      });
      expect(parseRealColumns(undefined)).toBeUndefined();
   });
});
