// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reads of a DuckLake catalog report where their time went: the wait for the
 * DuckDB session (`gate_wait_ms`) apart from the run (`exec_ms`), with the
 * native pool, the native calls in flight, and the opaque ids of the
 * instance and session they ran on.
 *
 * The catalog is in a local file, attached on one DuckDB connection, and read
 * by a Malloy query, as an extract's copy is read. While a holder keeps that
 * session's gate, several reads arrive and queue on it, as concurrent reads
 * over one catalog do: each record's wait covers the hold, and the holder's
 * release is before every grant.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../src/logger";
import { withStatementGate } from "../../src/service/duckdb/duckdb_statement_gate";
import { toMalloyConfig } from "../../src/service/model/model_runtime";
import { prepareAndRun } from "../../src/service/query/query_execution";
import {
   nativePoolSize,
   sessionQueueDepthForTests,
} from "../../src/service/duckdb/statement_timing";
// Installs the statement gate, as the server does at startup.
import "../../src/service/connections/connection";

setDefaultTimeout(120_000);

const DESTINATION = "lake";
const READS = 4;

describe.skipIf(process.platform === "win32")(
   "statement_usage on reads of a DuckLake catalog",
   () => {
      const root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "wait-split-")),
      );
      let destination: DuckDBConnection;

      beforeAll(async () => {
         const lake = path.join(root, "lake");
         fs.mkdirSync(path.join(lake, "data"), { recursive: true });
         destination = new DuckDBConnection(
            DESTINATION,
            path.join(root, "serve.duckdb"),
         );
         await destination.runSQL("INSTALL ducklake");
         await destination.runSQL("LOAD ducklake");
         await destination.runSQL(
            `ATTACH 'ducklake:${path.join(lake, "catalog.ducklake")}' AS dl ` +
               `(DATA_PATH '${path.join(lake, "data")}/')`,
         );
         await destination.runSQL(
            "CREATE TABLE dl.stored AS SELECT i AS x FROM range(1000) r(i)",
         );
      });

      afterAll(async () => {
         await destination?.close();
         fs.rmSync(root, { recursive: true, force: true });
      });

      /** One read of the catalog's table, metered on its connection. */
      function servedRead() {
         const config = toMalloyConfig(new Map([[DESTINATION, destination]]));
         const runnable = new Runtime({ config })
            .loadModel(`source: s is ${DESTINATION}.table('dl.stored')`)
            .loadQuery("run: s -> { aggregate: n is count() }");
         return prepareAndRun(
            runnable as never,
            {},
            {
               abortSignal: undefined,
               maxRows: 10,
               queryMetadata: () => undefined,
               shown: async ({ sql }: { sql: string }) => sql,
               usage: {
                  // Metered as a managed connection is (query_metadata.ts,
                  // meteringReaders), the one an extract's copy is read on.
                  source: (connection: string) =>
                     connection === DESTINATION ? { connection } : undefined,
                  environment: "e",
                  package: "p",
               },
            },
         );
      }

      it("each record splits its wait for the session from its run", async () => {
         // Warm the session (its setup), so each read below is one statement.
         (await servedRead()).usage?.emit();

         const info = spyOn(logger, "info");
         try {
            let release!: () => void;
            const held = new Promise<void>((resolve) => (release = resolve));
            let holding!: () => void;
            const isHeld = new Promise<void>((resolve) => (holding = resolve));
            const holder = withStatementGate(destination, async () => {
               holding();
               await held;
            });
            await isHeld;
            const reads = Array.from({ length: READS }, () => servedRead());
            // Every read compiled and queued behind the holder.
            const deadline = Date.now() + 60_000;
            while (sessionQueueDepthForTests(destination) < READS + 1) {
               if (Date.now() > deadline) throw new Error("reads never queued");
               await new Promise((resolve) => setTimeout(resolve, 5));
            }
            release();
            await holder;
            const runs = await Promise.all(reads);
            for (const run of runs) {
               expect(run.result.data.rowCount).toBe(1);
               run.usage?.emit();
            }

            const records = (
               info.mock.calls as unknown as [unknown, Record<string, number>][]
            )
               .filter((c) => c[0] === "statement_usage")
               .map((c) => c[1]);
            expect(records).toHaveLength(READS);
            for (const r of records) {
               expect(r).toMatchObject({
                  connection: DESTINATION,
                  surface: "serve",
                  status: "ok",
                  native_pool: nativePoolSize(),
               });
               for (const key of [
                  "gate_wait_ms",
                  "exec_ms",
                  "native_in_flight",
                  "instance",
                  "session",
                  "session_in_flight",
               ]) {
                  expect(Number.isInteger(r[key])).toBe(true);
               }
               expect(r.gate_wait_ms + r.exec_ms).toBe(r.duration_ms);
               // Queued behind the holder at least.
               expect(r.session_in_flight).toBeGreaterThanOrEqual(1);
            }
            // One destination, one session, one instance.
            expect(new Set(records.map((r) => r.session)).size).toBe(1);
            expect(new Set(records.map((r) => r.instance)).size).toBe(1);
            // The reads queued in arrival order, each behind the holder and
            // the reads before it.
            expect(
               records.map((r) => r.session_in_flight).sort((x, y) => x - y),
            ).toEqual(Array.from({ length: READS }, (_, i) => i + 1));
         } finally {
            info.mockRestore();
         }
      });
   },
);
