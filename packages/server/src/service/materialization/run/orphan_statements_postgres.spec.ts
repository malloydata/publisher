// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// On a real Postgres (PUBLISHER_TEST_POSTGRES_URL): the statement a dead
// process left running for a run is found by its build session's
// application_name, and by the backend its target recorded, and cancelled;
// a statement of another run, or a backend whose start does not match, is
// left alone.

import { describe, expect, it } from "bun:test";
import { PostgresConnection } from "@malloydata/db-postgres";
import { Client } from "pg";
import { applicationName } from "../../sessions/postgres_sessions";
import { cancelOrphanedStatements } from "./orphan_statements";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** A session named as run `runId`'s build session, running `pg_sleep(seconds)`. */
async function orphan(runId: string, seconds: number) {
   const client = new Client({
      connectionString: url,
      application_name: applicationName("build", `build/${runId}`),
   });
   await client.connect();
   const backend = (
      await client.query(
         "SELECT pg_backend_pid() AS pid, backend_start::text AS start FROM pg_stat_activity WHERE pid = pg_backend_pid()",
      )
   ).rows[0] as { pid: number; start: string };
   const sleeping = client
      .query(`SELECT pg_sleep(${seconds})`)
      .then(() => "finished")
      .catch((err: { code?: string }) => err.code ?? "failed");
   // Running once the database shows it active.
   const watcher = new Client({ connectionString: url });
   await watcher.connect();
   for (let i = 0; i < 50; i++) {
      const { rows } = await watcher.query(
         "SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'active'",
         [backend.pid],
      );
      if (rows.length > 0) break;
      await new Promise((r) => setTimeout(r, 100));
   }
   await watcher.end();
   return { client, backend, sleeping };
}

describe.skipIf(!url)("an interrupted run's statements on Postgres", () => {
   it("cancels the run's statement and confirms none is left, leaving another run's alone", async () => {
      const mine = await orphan("run-orphan-a", 30);
      const theirs = await orphan("run-orphan-b", 3);
      const connection = new PostgresConnection(
         "pg",
         () => ({}),
         async () => ({
            connectionString: url,
         }),
      );
      try {
         const stopped = await cancelOrphanedStatements(
            connection,
            { id: "run-orphan-a", createdAt: new Date(), startedAt: null },
            {
               connectionName: "pg",
               backend: {
                  pid: mine.backend.pid,
                  backendStart: mine.backend.start,
               },
            },
            (ms) => new Promise((r) => setTimeout(r, Math.min(ms, 200))),
         );
         expect(stopped).toBe(true);
         // 57014: canceling statement due to user request.
         expect(await mine.sleeping).toBe("57014");
         expect(await theirs.sleeping).toBe("finished");
      } finally {
         await mine.client.end();
         await theirs.client.end();
         await connection.close();
      }
   }, 30_000);
});
