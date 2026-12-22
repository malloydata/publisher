// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Closing a DuckDB connection whose explicit transaction is open on a
// Postgres-backed catalog, after the server terminated that catalog's
// sessions, aborts the process on DuckDB 1.5.x (duckdb/duckdb-postgres#684,
// duckdb/duckdb#26132). Each case runs in a child process
// (test_helpers/open_transaction_close_fixture.ts), so an abort fails that case
// alone: the build session must survive it, and a raw connection that skips
// the rollback must not, until DuckDB 2.0.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a superuser URL for a Postgres
// the test may create and drop databases in.

import { version as duckDBVersion } from "@duckdb/node-api";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import path from "node:path";
import { Client } from "pg";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** DuckDB before 2.0 aborts on this close; 2.0 fixed it. */
const ABORTS_ON_CLOSE = /^v?1\./.test(duckDBVersion());

describe.skipIf(!PG_URL)(
   "closing a DuckDB connection whose Postgres catalog session died mid-transaction",
   () => {
      let admin: Client;
      const databases: string[] = [];
      let round = 0;

      beforeAll(async () => {
         admin = new Client({ connectionString: PG_URL });
         await admin.connect();
      });

      afterAll(async () => {
         for (const db of databases) {
            await admin.query(`DROP DATABASE IF EXISTS "${db}" WITH (FORCE)`);
         }
         await admin.end();
      });

      async function freshDatabase(): Promise<string> {
         const name = `open_txn_${process.pid}_${round++}`;
         await admin.query(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
         await admin.query(`CREATE DATABASE "${name}"`);
         databases.push(name);
         return name;
      }

      async function runFixture(mode: "session" | "raw") {
         const database = await freshDatabase();
         const child = Bun.spawn(
            [
               process.execPath,
               path.join(
                  import.meta.dir,
                  "../../test_helpers/open_transaction_close_fixture.ts",
               ),
               mode,
            ],
            {
               cwd: path.join(import.meta.dir, "../../.."),
               env: {
                  ...process.env,
                  OPEN_TXN_FIXTURE_URL: PG_URL,
                  OPEN_TXN_FIXTURE_DATABASE: database,
               },
               stdout: "pipe",
               stderr: "pipe",
               // Below the case's timeout, so a hung child fails with its stderr.
               timeout: 90_000,
            },
         );
         const [stdout, stderr, exitCode] = await Promise.all([
            new Response(child.stdout).text(),
            new Response(child.stderr).text(),
            child.exited,
         ]);
         const line = stdout
            .split(/\r?\n/)
            .find((l) => l.startsWith("RESULT "));
         return {
            exitCode,
            signal: child.signalCode,
            stderr,
            result: line
               ? (JSON.parse(line.slice("RESULT ".length)) as Record<
                    string,
                    unknown
                 >)
               : undefined,
         };
      }

      it("a build session rolls back before it closes, so dispose() after the catalog died exits 0", async () => {
         const run = await runFixture("session");
         // Exit 134 (SIGABRT) is the close's implicit rollback throwing from ClientContext::Destroy.
         expect({
            exitCode: run.exitCode,
            signal: run.signal,
            stderr: run.exitCode === 0 ? "" : run.stderr,
         }).toEqual({ exitCode: 0, signal: null, stderr: "" });
         expect(run.result).toMatchObject({
            transaction: "the build failed after its catalog died",
            disposed: true,
            hardClose: "disconnected",
         });
         expect(run.result?.killed).toBeGreaterThan(0);
      }, 120_000);

      // TODO(duckdb-2.0): on DuckDB 2.0 this close exits 0. When @malloydata/db-duckdb moves to it, ABORTS_ON_CLOSE turns false and this case asserts the exit 0, which is the signal to revisit the rule in duckdb_open_transaction.ts.
      it(`a raw connection closed with the transaction open ${ABORTS_ON_CLOSE ? "aborts the process (DuckDB 1.5.x)" : "exits 0"}`, async () => {
         const run = await runFixture("raw");
         if (ABORTS_ON_CLOSE) {
            expect(
               run.exitCode === 134 || run.signal === "SIGABRT",
               `The close no longer aborts on DuckDB ${duckDBVersion()}: exit ${run.exitCode}, signal ${run.signal}. If DuckDB fixed duckdb-postgres#684 in this release, widen ABORTS_ON_CLOSE.\n${run.stderr}`,
            ).toBe(true);
            expect(run.result).toBeUndefined();
         } else {
            expect({ exitCode: run.exitCode, signal: run.signal }).toEqual({
               exitCode: 0,
               signal: null,
            });
            expect(run.result).toMatchObject({ closed: true });
         }
      }, 120_000);
   },
);
