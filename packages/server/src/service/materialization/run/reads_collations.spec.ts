// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which dialects' collations Publisher reads, by `dialectReadsCollations`
 * (domain/column_contract.ts), the one answer the run's catalog reads, its
 * contract capture and the simulated build ask: every registered dialect,
 * spellings the table does not register, and the empty name.
 */

import { describe, expect, it } from "bun:test";
import { dialectReadsCollations } from "../domain/column_contract";
import { CAPABILITIES } from "../domain/dialect";

const UNREGISTERED = [
   "",
   "bigquery",
   "BigQuery",
   "DuckDB",
   "POSTGRES",
   "postgresql",
   "ducklake",
   "motherduck",
   "redshift",
];

describe("dialectReadsCollations", () => {
   it("reads exactly DuckDB, Postgres and BigQuery's collations", () => {
      expect(
         Object.keys(CAPABILITIES)
            .filter((d) => dialectReadsCollations(d) === true)
            .sort(),
      ).toEqual(["duckdb", "postgres", "standardsql"]);
      for (const d of Object.keys(CAPABILITIES)) {
         expect(typeof dialectReadsCollations(d)).toBe("boolean");
      }
   });

   it("reads none for a name the table does not register, the empty one included", () => {
      for (const dialect of UNREGISTERED) {
         expect([dialect, dialectReadsCollations(dialect) === true]).toEqual([
            dialect,
            false,
         ]);
      }
      expect(dialectReadsCollations("")).toBeUndefined();
      expect(dialectReadsCollations(undefined)).toBeUndefined();
   });
});
