// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The run's `readsCollations` and the contract's `dialectReadsCollations`
 * answer the same question (does Publisher read how a dialect compares its
 * strings?) from two tables. Pinned against each other over every
 * registered dialect, spellings it does not register, and the empty name,
 * before one replaces the other.
 */

import { describe, expect, it } from "bun:test";
import { dialectReadsCollations } from "../domain/column_contract";
import { CAPABILITIES } from "../domain/dialect";
import { readsCollations } from "./warehouse_sql";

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

describe("readsCollations and dialectReadsCollations", () => {
   it("agree on every registered dialect", () => {
      for (const dialect of Object.keys(CAPABILITIES)) {
         expect([dialect, readsCollations(dialect)]).toEqual([
            dialect,
            dialectReadsCollations(dialect) === true,
         ]);
      }
   });

   it("read exactly DuckDB, Postgres and BigQuery's collations", () => {
      expect(
         Object.keys(CAPABILITIES)
            .filter((d) => readsCollations(d))
            .sort(),
      ).toEqual(["duckdb", "postgres", "standardsql"]);
   });

   it("read none for a name the table does not register, the empty one included", () => {
      for (const dialect of UNREGISTERED) {
         expect([dialect, readsCollations(dialect)]).toEqual([dialect, false]);
         expect([dialect, dialectReadsCollations(dialect) === true]).toEqual([
            dialect,
            false,
         ]);
      }
   });
});
