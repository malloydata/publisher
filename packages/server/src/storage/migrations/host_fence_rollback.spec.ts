// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Migration 0034 (`materializations.host_fence`, the host's fence) is safe to
 * roll back from: the release before, which knows migrations only through
 * 0033, opens a store this migration changed, and its run writes, which never
 * name the column, still land.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "../duckdb/DuckDBConnection";
import { MIGRATIONS } from "./index";
import { materializationHostFence } from "./0034_materialization_host_fence";
import { migrate } from "./runner";

let dir: string;
let db: DuckDBConnection;

beforeEach(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "host-fence-rollback-"));
   db = new DuckDBConnection(path.join(dir, "publisher.db"));
   await db.initialize();
});

afterEach(async () => {
   await db.close().catch(() => undefined);
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("migration 0034_materialization_host_fence", () => {
   it("is registered, and says the release before can read the store", () => {
      expect(MIGRATIONS).toContain(materializationHostFence);
      expect(materializationHostFence.id).toBe(34);
      expect(materializationHostFence.compatibleWithPrior).toBe(true);
   });

   it("leaves a store the release before opens, and writes runs to, without the column", async () => {
      await migrate(
         db,
         MIGRATIONS.filter((m) => m.id <= materializationHostFence.id),
      );
      // The release before: its migrations end at 0033.
      const before = MIGRATIONS.filter(
         (m) => m.id < materializationHostFence.id,
      );
      await expect(migrate(db, before)).resolves.toBeDefined();
      // Its run write names the columns it knows, so host_fence stays NULL.
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('e', 'env', '/x', now(), now())",
      );
      await db.run(
         `INSERT INTO materializations (id, environment_id, package_name, status, metadata, created_at, updated_at)
          VALUES ('r1', 'e', 'p', 'PENDING', '{"fence":3}', now(), now())`,
      );
      const rows = await db.all<{ host_fence: unknown }>(
         "SELECT host_fence FROM materializations WHERE id = 'r1'",
      );
      expect(rows).toEqual([{ host_fence: null }]);
   });
});
