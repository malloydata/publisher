// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build gate on a database build (D8 in docs/testing-design.md): the
 * source's error-severity data tests run on the staging table, after the
 * contract read and before the swap. A failure drops the staging table and
 * leaves the served table as it was, failing the source `tests_failed`; a
 * pass swaps the new table in. Over a real DuckDB, so the SQL the gate
 * writes is the SQL a warehouse runs.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import fs from "fs";
import os from "os";
import path from "path";
import { Manifest } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { BuildTestsFailedError } from "../../../errors";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { createMocks } from "../../../test_helpers/materialization_service_harness";
import type { GateTest } from "../../testing/build_gate";
import { classifyBuildError } from "./build_failure_class";

const GATE: GateTest[] = [
   {
      name: "orders.order_id.unique",
      column: "order_id",
      check: { kind: "unique" },
      maxFailures: 0,
   },
   {
      name: "orders.region.accepted_values",
      column: "region",
      check: { kind: "accepted_values", values: ["amer", "emea", "it's"] },
      maxFailures: 0,
   },
   {
      name: "orders.rows",
      check: { kind: "rows", min: 1 },
      maxFailures: 0,
   },
];

describe("the build gate on a database build", () => {
   let ctx: ReturnType<typeof createMocks>;
   let db: DuckDBConnection;
   let dir: string;

   beforeEach(async () => {
      ctx = createMocks();
      // A file of its own: an in-memory database is shared by name across
      // the specs one process runs.
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "build-gate-"));
      db = new DuckDBConnection("gate", path.join(dir, "gate.duckdb"));
      // The table that serves now, from an earlier build.
      await db.runSQL(
         `CREATE TABLE orders_v1 AS SELECT 1 AS order_id, 'amer' AS region`,
      );
   });
   afterEach(async () => {
      await db.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   function build(sql: string, testGate: GateTest[]): Promise<unknown> {
      return (
         ctx.service.collaborators as unknown as {
            buildOneSource: (options: unknown) => Promise<unknown>;
         }
      ).buildOneSource({
         persistSource: fakeSource({
            name: "orders",
            sourceEntityId: "abcdef1234567890",
            sql,
            dialectName: "duckdb",
         }),
         instruction: {
            sourceEntityId: "abcdef1234567890",
            materializedTableId: "mt-1",
            physicalTableName: "orders_v1",
            realization: "COPY",
         },
         connection: db,
         manifest: new Manifest(),
         environment: {
            getApiConnection: () => {
               throw new Error("no connection config in this database test");
            },
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         builtEntries: {},
         testGate,
      });
   }

   async function served(): Promise<unknown[]> {
      const { rows } = await db.runSQL(
         "SELECT order_id, region FROM orders_v1 ORDER BY order_id",
      );
      return rows;
   }

   async function tables(): Promise<string[]> {
      const { rows } = await db.runSQL(
         "SELECT table_name FROM information_schema.tables ORDER BY 1",
      );
      return rows.map((r) => String(r.table_name));
   }

   it("refuses a build whose rows fail a test, and the previous table keeps serving", async () => {
      let err: unknown;
      try {
         await build(
            `SELECT * FROM (VALUES (1, 'amer'), (2, 'emea'), (2, 'emea'), (3, 'mars')) AS t(order_id, region)`,
            GATE,
         );
      } catch (e) {
         err = e;
      }
      expect(err).toBeInstanceOf(BuildTestsFailedError);
      const refusal = err as BuildTestsFailedError;
      expect(refusal.code).toBe("tests_failed");
      expect(refusal.failed.map((f) => f.name)).toEqual([
         "orders.order_id.unique",
         "orders.region.accepted_values",
      ]);
      // Counts only: the failing values never reach the refusal.
      expect(refusal.message).toContain(
         "orders.order_id.unique: 1 failing row, 0 allowed",
      );
      expect(refusal.message).not.toContain("mars");
      // Not retryable: the same rows fail the same way.
      expect(classifyBuildError(err)).toBe(false);
      expect(await served()).toEqual([{ order_id: 1, region: "amer" }]);
      // The staging table is gone.
      expect(await tables()).toEqual(["orders_v1"]);
   });

   it("swaps in a build whose rows pass every test", async () => {
      await build(
         `SELECT * FROM (VALUES (1, 'amer'), (2, 'it''s')) AS t(order_id, region)`,
         GATE,
      );
      expect(await served()).toEqual([
         { order_id: 1, region: "amer" },
         { order_id: 2, region: "it's" },
      ]);
   });

   it("leaves a test on a column the table does not have to a data run", async () => {
      await build(`SELECT 7 AS order_id, 'amer' AS region`, [
         {
            name: "orders.discount.not_null",
            column: "discount",
            check: { kind: "not_null" },
            maxFailures: 0,
         },
      ]);
      expect(await served()).toEqual([{ order_id: 7, region: "amer" }]);
   });

   it("refuses an empty build under rows.min", async () => {
      let err: unknown;
      try {
         await build(
            `SELECT 1 AS order_id, 'amer' AS region WHERE false`,
            GATE,
         );
      } catch (e) {
         err = e;
      }
      expect(err).toBeInstanceOf(BuildTestsFailedError);
      expect((err as Error).message).toContain(
         "orders.rows: the table has 0 rows; expected at least 1",
      );
      expect(await served()).toEqual([{ order_id: 1, region: "amer" }]);
   });
});
