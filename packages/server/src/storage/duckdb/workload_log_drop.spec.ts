// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { DuckDBConnection } from "./DuckDBConnection";
import { initializeSchema } from "./schema";
import { forgetMigrationLedger } from "../../test_helpers/pre_ledger_store";

/**
 * An earlier release's workload log store wrote access records (callers,
 * given names) into `workload_log` and pruned them to a retention window.
 * The store and its pruning are gone, so startup drops the table rather than
 * keep its rows forever.
 */

let dir: string;

beforeEach(async () => {
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "duckdb-workload-log-drop-"));
});

afterEach(async () => {
   await fs.rm(dir, { recursive: true, force: true }).catch(() => undefined);
});

const tableExists = async (db: DuckDBConnection) =>
   (
      await db.all<{ name: string }>(
         "SELECT table_name AS name FROM information_schema.tables WHERE table_name = 'workload_log'",
      )
   ).length > 0;

describe("the retired workload_log table", () => {
   it("is dropped at startup on a database an earlier release initialized", async () => {
      const db = new DuckDBConnection(path.join(dir, "publisher.duckdb"));
      await db.initialize();
      await initializeSchema(db);
      // As an earlier release left it, with a row.
      await db.run(
         "CREATE TABLE workload_log (recorded_at TIMESTAMP NOT NULL, caller VARCHAR, record JSON NOT NULL)",
      );
      await db.run(
         `INSERT INTO workload_log VALUES (now(), 'alice', '{"caller":"alice"}')`,
      );
      expect(await tableExists(db)).toBe(true);
      await forgetMigrationLedger(db);

      await initializeSchema(db);
      expect(await tableExists(db)).toBe(false);
      // And a later boot, with nothing to drop, starts as before.
      await initializeSchema(db);
      expect(await tableExists(db)).toBe(false);
   });
});
