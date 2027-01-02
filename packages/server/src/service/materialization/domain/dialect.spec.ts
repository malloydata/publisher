// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { getDialect } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   CAPABILITIES,
   capabilitiesOf,
   dialectsWith,
   type DialectName,
   type DialectRow,
} from "./dialect";

/** Every capability and fact but the leaf budget, which is a number. */
type Flag = Exclude<keyof DialectRow, "leafBudget">;

/**
 * Which dialects have each capability, as decided. A change here changes what
 * a dialect is allowed to do, so it says why in its commit.
 */
const DECIDED: Record<Flag, DialectName[]> = {
   incrementalSourceRange: ["duckdb", "postgres", "snowflake", "standardsql"],
   incrementalTargetDml: ["duckdb", "postgres", "snowflake", "standardsql"],
   merge: ["duckdb", "postgres", "snowflake", "standardsql"],
   mergeGatedByServerVersion: ["postgres"],
   decodedTablePath: ["duckdb", "postgres", "snowflake", "standardsql"],
   passthroughNumericAsDouble: ["postgres"],
   // A kept table a probe cannot see may be hidden by a grant, not gone.
   catalogHidesTables: ["mysql", "snowflake"],
   transactionalSwap: ["duckdb", "postgres"],
   relationProbe: [
      "databricks",
      "duckdb",
      "postgres",
      "snowflake",
      "sqlserver",
      "standardsql",
      "trino",
   ],
   tableOwnership: [
      "databricks",
      "duckdb",
      "mysql",
      "postgres",
      "presto",
      "snowflake",
      "sqlserver",
      "standardsql",
      "trino",
   ],
   needsQualifiedTable: ["standardsql"],
   caseBlindColumnNames: [
      "databricks",
      "duckdb",
      "mysql",
      "presto",
      "sqlserver",
      "standardsql",
      "trino",
   ],
   renamesCaseFoldedColumn: ["duckdb"],
   nestedColumns: ["duckdb", "standardsql"],
   driverKeepsBigIntegers: ["duckdb"],
   liveRoundsBigIntegersMeasured: ["postgres"],
   liveWritesFloat4Shortest: ["postgres"],
   castsToIntegerType: [
      "databricks",
      "duckdb",
      "postgres",
      "presto",
      "snowflake",
      "sqlserver",
      "standardsql",
      "trino",
   ],
   onlyBigIntegerType: ["standardsql"],
   // A sum of BIGINTs stored as a type Malloy reads as a float (#3575).
   bigIntegerSumType: ["duckdb", "postgres"],
   bigIntegerSumCast: ["duckdb"],
   foldsTableNameCase: ["databricks", "duckdb", "presto", "sqlserver", "trino"],
   utcSessions: ["duckdb"],
   naiveWatermarkExact: [
      "databricks",
      "duckdb",
      "mysql",
      "postgres",
      "snowflake",
      "sqlserver",
      "standardsql",
   ],
   bytewiseStringCompare: ["duckdb", "postgres", "snowflake", "standardsql"],
   // A string column's comparison is read only where it can be: BigQuery is
   // byte-exact, DuckDB and Postgres are probed (`serve/admission_lookup.ts`).
   stringCollation: ["duckdb", "postgres", "standardsql"],
   // Each names its catalog's statement in `connections/real_columns.ts`.
   realColumns: ["duckdb", "postgres", "snowflake", "standardsql"],
   // A SELECT is described without running it or creating an object only
   // here (simulated materialization reads nothing elsewhere): decided per
   // dialect, never inferred from another capability.
   describesWithoutRunning: ["duckdb", "postgres", "standardsql"],
   // An inlined join's bigint key reads both sides' native types at build.
   mixedBigintKeys: ["duckdb"],
   // BigQuery and Postgres refuse GROUP BY on some types (F-45); a pair
   // table's build groups.
   ungroupableTypes: ["postgres", "standardsql"],
   // Refused until the nightly proves TIMESTAMP_TZ groups as it compares.
   unprovenKeyGrouping: ["snowflake"],
   // A stored DOUBLE compares as live only where live's double orders NaN
   // as DuckDB does (not BigQuery's FLOAT64).
   binary64Types: ["duckdb", "postgres", "snowflake"],
   // On Snowflake and MySQL a condition alone is declined.
   answersInexactLive: ["postgres"],
   // Where a `name=`'s container is read (F-03); elsewhere it is not.
   containerCatalog: ["duckdb", "postgres", "snowflake", "standardsql"],
   caseSensitiveCollationNames: ["postgres"],
   // Its connector creates no table: a database `#(materialize)` is refused.
   readOnly: ["sqlserver"],
   // Its connector tags a statement beside its text, so a build's run tag
   // (`publisher_run`) rides with query metadata off.
   nativeQueryTag: ["snowflake", "standardsql"],
   orphanStatements: ["duckdb", "postgres", "snowflake", "standardsql"],
   stampsWithCreate: ["postgres"],
   // Fenced in place only where the epoch commits with the write (fence.ts).
   inPlaceFence: ["duckdb", "postgres"],
   displayName: ["standardsql"],
};

/** Each dialect's leaf budget, as decided (`domain/table_name.ts`). */
const DECIDED_LEAF_BUDGETS: Record<DialectName, number> = {
   duckdb: 120,
   postgres: 50,
   standardsql: 120,
   snowflake: 120,
   databricks: 120,
   trino: 50,
   presto: 50,
   mysql: 50,
   sqlserver: 115,
};

describe("the dialect table", () => {
   it("names only dialects Malloy registers", () => {
      for (const name of Object.keys(CAPABILITIES)) {
         expect(getDialect(name).name).toBe(name);
      }
   });

   for (const [capability, dialects] of Object.entries(DECIDED)) {
      it(`gives ${capability} to exactly the decided dialects`, () => {
         expect([...dialectsWith(capability as Flag)].sort()).toEqual(dialects);
      });
   }

   it("decides describesWithoutRunning for every dialect whose collations are read, and never infers it", () => {
      // A dialect whose collations become read must be decided here too:
      // described (its connector runs nothing to describe), or declined.
      const DECLINED: DialectName[] = [];
      for (const name of dialectsWith("stringCollation")) {
         expect({
            dialect: name,
            decided:
               DECIDED.describesWithoutRunning.includes(name) ||
               DECLINED.includes(name),
         }).toEqual({ dialect: name, decided: true });
      }
      // And no dialect describes that is not decided above.
      for (const name of dialectsWith("describesWithoutRunning")) {
         expect(DECIDED.describesWithoutRunning).toContain(name);
      }
   });

   it("reads a named dialect's row", () => {
      for (const name of Object.keys(CAPABILITIES) as DialectName[]) {
         expect(capabilitiesOf(name)).toBe(CAPABILITIES[name]);
      }
   });

   it("gives each dialect its decided leaf budget", () => {
      for (const name of Object.keys(CAPABILITIES) as DialectName[]) {
         expect(capabilitiesOf(name).leafBudget).toBe(
            DECIDED_LEAF_BUDGETS[name],
         );
      }
   });

   it("names the types BigQuery's GROUP BY refuses", () => {
      expect(capabilitiesOf("standardsql").ungroupableTypes).toEqual({
         malloy: ["json", "array", "record"],
         native: ["geography"],
      });
   });

   it("names the native types Postgres's GROUP BY refuses, and not jsonb", () => {
      const refused = capabilitiesOf("postgres").ungroupableTypes;
      expect(refused?.malloy).toEqual([]);
      expect(refused?.native).toContain("json");
      expect(refused?.native).toContain("xml");
      expect(refused?.native).toContain("point");
      expect(refused?.native).not.toContain("jsonb");
   });

   it("gives an unknown dialect no capability, and the least leaf budget", () => {
      for (const unknown of ["bigquery", "", "toString", undefined, null, 7]) {
         const { leafBudget, ...flags } = capabilitiesOf(unknown);
         expect(Object.values(flags).some(Boolean)).toBe(false);
         expect(Object.keys(flags).sort()).toEqual(Object.keys(DECIDED).sort());
         expect(leafBudget).toBe(50);
      }
   });
});
