// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { getDialect } from "@malloydata/malloy";
import { CAPABILITIES, type DialectName } from "./dialect";

/**
 * Why `leafBudget` and `nestedColumns` stay hand-kept rather than derived
 * from Malloy's `Dialect.maxIdentifierLength` and `supportsNesting`: the
 * derivation agrees in only some dialects. Malloy's numbers describe
 * Malloy's own SQL (its aliases, its nested queries), not the warehouse's
 * table-name limit or whether a stored table reads a nest back. Pinned so a
 * Malloy bump that moves either value shows here, and the hand value can be
 * looked at again.
 */

/** Per dialect: Malloy's value, then Publisher's. */
const LIMITS: Record<
   DialectName,
   {
      maxIdentifierLength: number;
      leafBudget: number;
      supportsNesting: boolean;
      nestedColumns: boolean;
   }
> = {
   duckdb: {
      maxIdentifierLength: 128,
      leafBudget: 120,
      supportsNesting: true,
      nestedColumns: true,
   },
   postgres: {
      maxIdentifierLength: 63,
      leafBudget: 50,
      supportsNesting: true,
      nestedColumns: false,
   },
   standardsql: {
      maxIdentifierLength: 128,
      leafBudget: 120,
      supportsNesting: true,
      nestedColumns: true,
   },
   snowflake: {
      maxIdentifierLength: 128,
      leafBudget: 120,
      supportsNesting: true,
      nestedColumns: false,
   },
   databricks: {
      maxIdentifierLength: 255,
      leafBudget: 120,
      supportsNesting: true,
      nestedColumns: false,
   },
   trino: {
      maxIdentifierLength: 128,
      leafBudget: 50,
      supportsNesting: true,
      nestedColumns: false,
   },
   presto: {
      maxIdentifierLength: 128,
      leafBudget: 50,
      supportsNesting: true,
      nestedColumns: false,
   },
   mysql: {
      maxIdentifierLength: 64,
      leafBudget: 50,
      supportsNesting: true,
      nestedColumns: false,
   },
   sqlserver: {
      maxIdentifierLength: 128,
      leafBudget: 115,
      supportsNesting: false,
      nestedColumns: false,
   },
};

describe("the dialect table's limits against Malloy's", () => {
   it("names every registered dialect", () => {
      expect(Object.keys(LIMITS).sort()).toEqual(
         Object.keys(CAPABILITIES).sort(),
      );
   });

   for (const [dialect, limits] of Object.entries(LIMITS)) {
      it(`${dialect}: Malloy's and Publisher's values are as pinned`, () => {
         const malloy = getDialect(dialect);
         const capabilities = CAPABILITIES[dialect as DialectName];
         expect({
            maxIdentifierLength: malloy.maxIdentifierLength,
            leafBudget: capabilities.leafBudget,
            supportsNesting: malloy.supportsNesting,
            nestedColumns: capabilities.nestedColumns,
         }).toEqual(limits);
      });
   }

   it("would change six leaf budgets and six nest flags if derived", () => {
      const rows = Object.values(LIMITS);
      const derivedBudget = (r: (typeof rows)[number]) =>
         Math.min(120, r.maxIdentifierLength - 13);
      expect(
         rows.filter((r) => derivedBudget(r) !== r.leafBudget),
      ).toHaveLength(6);
      expect(
         rows.filter((r) => r.supportsNesting !== r.nestedColumns),
      ).toHaveLength(6);
   });
});
