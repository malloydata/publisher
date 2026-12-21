// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Run as a child process by duckdb_open_transaction_close_postgres.spec.ts:
 * each case closes a DuckDB connection after the Postgres sessions behind its
 * open transaction were terminated, which aborts the process on DuckDB 1.5.x
 * unless the transaction was rolled back first (duckdb_open_transaction.ts).
 * Prints one `RESULT <json>` line and exits 0 when it survives.
 *
 * - `session`: an isolated build session on a DuckLake catalog in the
 *   database OPEN_TXN_FIXTURE_DATABASE. Inside `inTransaction`, after an
 *   INSERT, it terminates that database's backends and throws; then
 *   `dispose()`, reporting the outcome of its native hard close.
 * - `raw`: a bare `@duckdb/node-api` connection with that database attached
 *   as `postgres`, closed with its transaction still open: the control.
 *
 * OPEN_TXN_FIXTURE_URL is a superuser URL for the server, in the environment
 * rather than `ps`.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client } from "pg";
import { attachDuckLakeReadWrite } from "../service/connections/connection";
import { hardCloseOutcome } from "../service/duckdb/duckdb_hard_close";
import {
   createIsolatedBuildSession,
   inTransaction,
} from "../service/materialization/run/materialization_build_session";

const serverUrl = process.env.OPEN_TXN_FIXTURE_URL;
const database = process.env.OPEN_TXN_FIXTURE_DATABASE;
if (!serverUrl || !database) {
   throw new Error(
      "OPEN_TXN_FIXTURE_URL and OPEN_TXN_FIXTURE_DATABASE are required",
   );
}

/** The fixture's database on the same server, as a URL. */
function databaseUrl(): string {
   const url = new URL(serverUrl!);
   url.pathname = `/${database}`;
   return url.toString();
}

/** Terminate every backend of the fixture's database and wait for each to exit; how many it terminated. */
async function killBackends(): Promise<number> {
   const admin = new Client({ connectionString: serverUrl });
   await admin.connect();
   try {
      const { rows } = await admin.query<{ terminated: boolean }>(
         "SELECT pg_terminate_backend(pid, 5000) AS terminated FROM pg_stat_activity " +
            "WHERE datname = $1 AND pid <> pg_backend_pid()",
         [database],
      );
      return rows.filter((row) => row.terminated).length;
   } finally {
      await admin.end();
   }
}

const message = (error: unknown): string =>
   error instanceof Error ? error.message : String(error);

async function session() {
   const { session, dispose } = createIsolatedBuildSession("open_txn_fixture");
   const out: Record<string, unknown> = {};
   const dataPath = mkdtempSync(join(tmpdir(), "open-txn-lake-"));
   try {
      await attachDuckLakeReadWrite(session, "lake", {
         catalog: {
            postgresConnection: { connectionString: databaseUrl() },
         },
         storage: { bucketUrl: `${dataPath}/` },
      } as Parameters<typeof attachDuckLakeReadWrite>[2]);
      await session.runSQL("CREATE TABLE lake.t AS SELECT 1 AS id");
      try {
         await inTransaction(session, "lake.t", async () => {
            await session.runSQL("INSERT INTO lake.t VALUES (2)");
            out.killed = await killBackends();
            throw new Error("the build failed after its catalog died");
         });
         out.transaction = "committed";
      } catch (error) {
         out.transaction = message(error);
      }
   } finally {
      await dispose();
      rmSync(dataPath, { recursive: true, force: true });
   }
   out.disposed = true;
   // dispose() returning proves nothing about the native close: a skipped or deferred hard close never reaches the destructor that aborts.
   out.hardClose = hardCloseOutcome(session);
   return out;
}

async function raw() {
   const instance = await DuckDBInstance.create(":memory:");
   const connection = await instance.connect();
   await connection.run(
      `ATTACH '${databaseUrl().replace(/'/g, "''")}' AS pg (TYPE postgres)`,
   );
   await connection.run("CREATE TABLE pg.t AS SELECT 1 AS id");
   await connection.run("BEGIN TRANSACTION");
   await connection.run("INSERT INTO pg.t VALUES (2)");
   const killed = await killBackends();
   // No ROLLBACK: the close's implicit rollback is the one that aborts.
   connection.closeSync();
   instance.closeSync();
   return { killed, closed: true };
}

const [mode] = process.argv.slice(2);
const result =
   mode === "session"
      ? await session()
      : mode === "raw"
        ? await raw()
        : (() => {
             throw new Error(`Unknown fixture mode: ${mode}`);
          })();
console.log(`RESULT ${JSON.stringify(result)}`);
process.exit(0);
