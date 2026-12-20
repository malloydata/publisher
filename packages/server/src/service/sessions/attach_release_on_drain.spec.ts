// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { installSettings } from "../../test_helpers/settings_env";
import { holdAttachReservation } from "./duckdb_attach";

/**
 * A released DuckDB connection's attaches keep their Postgres sessions
 * until the native calls still running on it settle: its disconnect waits
 * for them, and so must its attaches' reservations, or the database would
 * admit more than its cap meanwhile.
 */
describe("a closed DuckDB connection's attach reservations", () => {
   it("are given back only once its running query settles", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      });
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "attach-drain-"));
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "duck",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            },
         ],
         dir,
      );
      try {
         const connection =
            (await config.malloyConfig.connections.lookupConnection(
               "duck",
            )) as unknown as DuckDBConnection;
         await connection.runSQL("SELECT 1");
         let released = false;
         holdAttachReservation(connection, "pg", {
            sessions: 1,
            release: () => {
               released = true;
            },
         });
         const query = connection.runSQL(
            "SELECT count(*) AS n FROM range(300000000) t(x) WHERE x % 7 = 0",
         );
         // Let the query reach native code before releasing the connection.
         await new Promise((r) => setTimeout(r, 50));
         await config.releaseConnections();
         expect(released).toBe(false);
         await query;
         await new Promise((r) => setTimeout(r, 20));
         expect(released).toBe(true);
      } finally {
         restore();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
