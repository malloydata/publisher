// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which change of a DuckDB column's type an input refuses, over captures and
// checks of a real DuckDB. type_changes_postgres.spec.ts has Postgres's.

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { describe, expect, it } from "bun:test";
import { recordConnectionType } from "../connections/connection_type";
import { Change, type Stand } from "../../test_helpers/type_changes";

/**
 * A value before and now, and how a table stands then. `inText`: a `.sql()`
 * text by Malloy's words alone, where that is not the same.
 */
const PAIRS: [before: string, now: string, table: Stand, inText?: Stand][] = [
   ["TIMESTAMP '2024-01-01'", "TIMESTAMPTZ '2024-01-01'", "refused"],
   [`'{"a":1}'::JSON`, `'{"a":1}'`, "refused"],
   [`'{"a":1}'::JSON`, "MAP {'a': 1}", "refused"],
   ["'x'::BLOB", `'{"a":1}'::JSON`, "refused"],
   [
      "{'a': TIMESTAMP '2024-01-01'}",
      "{'a': TIMESTAMPTZ '2024-01-01'}",
      "refused",
   ],
   ["[TIMESTAMP '2024-01-01']", "[TIMESTAMPTZ '2024-01-01']", "refused"],
   ["MAP {'a': 1}", "MAP {'a': 'x'}", "refused", "silent"],
   ["INTERVAL 1 DAY", "'x'::BLOB", "refused"],
   ["TIME '10:00'", "TIMETZ '10:00:00+02'", "refused", "silent"],
   ["1::INTEGER", "1::DECIMAL(12,2)", "refused"],
   ["1::DECIMAL(18,2)", "1::DOUBLE", "refused", "silent"],
   ["1::DECIMAL(20,4)", "1::DECIMAL(18,3)", "warns", "silent"],
   ["TIMESTAMP '2024-01-01'", "TIMESTAMP_NS '2024-01-01'", "refused"],
   ["'a'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID", "refused"],
];

describe("a DuckDB column of another type", () => {
   for (const [before, now, table, inText = table] of PAIRS) {
      it(`${before} -> ${now}: ${table}`, async () => {
         for (const isProxy of [false, true]) {
            const db = new DuckDBConnection("d", ":memory:");
            try {
               if (isProxy) {
                  recordConnectionType(db, "publisher", {
                     config: { name: "d", type: "publisher" },
                  });
               }
               await db.runSQL(
                  `CREATE OR REPLACE TABLE t AS SELECT ${before} AS c`,
               );
               const change = await Change.of(db, "t");
               await db.runSQL(
                  `CREATE OR REPLACE TABLE t AS SELECT ${now} AS c`,
               );
               await change.check();
               expect(await change.stands()).toEqual({
                  table,
                  oldTable: table,
                  sql: isProxy ? inText : table,
                  oldSql: inText,
               });
            } finally {
               await db.close();
            }
         }
      });
   }
});
