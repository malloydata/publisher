// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R2: a database-tier build stopped while its CTAS runs cancels the job in
 * the warehouse, where the driver can: the run's signal reaches the
 * driver's own cancel through Publisher's connection (BigQuery's job cancel,
 * Snowflake's statement cancel). Postgres and SQL Server are cancelled by the
 * session broker (build_cancel_scope.spec.ts). Nothing here reaches a
 * warehouse: each driver's client is a stub below its cancel.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import type { Connection, PersistSource } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { expectRefused } from "../../../test_helpers/expect_refused";
import { PublisherSnowflakeConnection } from "../../connections/snowflake_connection";
import { DatabaseTier } from "./database_build_strategy";
import type { DatabaseBuildRequest } from "./tier";

/** A full rebuild of `by_station` on `connection`, under `signal`. */
function rebuild(
   connection: Connection,
   dialect: string,
   signal: AbortSignal,
): Promise<unknown> {
   const request = {
      persistSource: {
         name: "by_station",
         connectionName: "wh",
         dialectName: dialect,
      } as unknown as PersistSource,
      instruction: {
         sourceEntityId: "00000000-0000-0000-0000-000000000001",
         physicalTableName: "by_station",
      },
      connection,
      manifest: { update: () => {} },
      buildSQL: "SELECT 1 AS one",
      runOptions: {},
      upstreamReuse: {},
      signal,
   } as unknown as DatabaseBuildRequest;
   return (
      new DatabaseTier() as unknown as {
         buildInFull(r: DatabaseBuildRequest): Promise<unknown>;
      }
   ).buildInFull(request);
}

/** `built`, or a rejection naming the hang when the cancel never reached the driver. */
function within(built: Promise<unknown>, ms = 5000): Promise<unknown> {
   let timer: ReturnType<typeof setTimeout>;
   return Promise.race([
      built,
      new Promise((_resolve, reject) => {
         timer = setTimeout(
            () => reject(new Error(`still running ${ms} ms after its stop`)),
            ms,
         );
      }),
   ]).finally(() => clearTimeout(timer));
}

/** Resolves once `ready()` is true, polling between macrotasks. */
async function until(ready: () => boolean): Promise<void> {
   for (let i = 0; i < 500 && !ready(); i++) {
      await new Promise((r) => setTimeout(r, 2));
   }
   expect(ready()).toBe(true);
}

describe("R2: a stopped build cancels its warehouse job", () => {
   it("BigQuery: the CTAS's job is cancelled", async () => {
      const connection = new BigQueryConnection({
         name: "wh",
         projectId: "p",
         billingProjectId: "p",
      } as never);
      const cancelled: string[] = [];
      let ctasStarted = false;
      (
         connection as unknown as {
            createBigQueryJob: (o: { query: string }) => Promise<unknown>;
         }
      ).createBigQueryJob = async ({ query }) => {
         const ctas = /CREATE/i.test(query);
         if (ctas) ctasStarted = true;
         return {
            cancel: async () => {
               cancelled.push(query);
            },
            // A CTAS that keeps running until it is cancelled; any other
            // statement (the staging drops) completes at once.
            getQueryResults: (
               _options: unknown,
               callback: (
                  err: unknown,
                  rows: unknown[],
                  next: unknown,
                  response: unknown,
               ) => void,
            ) =>
               callback(null, [], null, {
                  jobComplete: !ctas,
                  totalRows: "0",
               }),
         };
      };
      const run = new AbortController();
      const built = rebuild(
         connection as unknown as Connection,
         "standardsql",
         run.signal,
      );
      await until(() => ctasStarted);
      run.abort();
      // The driver's own error; the run settles CANCELLED from its signal.
      await expectRefused(within(built), /was aborted before/);
      expect(cancelled.filter((q) => /CREATE/i.test(q))).toHaveLength(1);
   });

   it("Snowflake: the CTAS's statement is cancelled", async () => {
      const connection = new PublisherSnowflakeConnection("wh", {
         connOptions: {
            account: "test-account",
            username: "test-user",
            warehouse: "test-warehouse",
            password: "pw",
         },
         poolOptions: { min: 0, max: 1 },
      });
      const cancelled: string[] = [];
      let ctasStarted = false;
      const session = {
         execute: (statement: {
            sqlText: string;
            complete: (err: unknown, stmt: unknown, rows?: unknown[]) => void;
         }) => {
            const ctas = /CREATE/i.test(statement.sqlText);
            if (ctas) ctasStarted = true;
            else setImmediate(() => statement.complete(null, {}, []));
            return {
               cancel: () => {
                  cancelled.push(statement.sqlText);
                  setImmediate(() =>
                     statement.complete(new Error("cancelled"), {}),
                  );
               },
            };
         },
      };
      const executor = (
         connection as unknown as { executor: Record<string, unknown> }
      ).executor;
      executor.pool_ = {
         use: async (fn: (conn: unknown) => Promise<unknown>) => fn(session),
      };
      executor.ensureSessionInitialized = async () => undefined;
      const run = new AbortController();
      const built = rebuild(
         connection as unknown as Connection,
         "snowflake",
         run.signal,
      );
      await until(() => ctasStarted);
      run.abort();
      // The driver's own error; the run settles CANCELLED from its signal.
      await expectRefused(within(built), /^cancelled$/);
      expect(cancelled.filter((q) => /CREATE/i.test(q))).toHaveLength(1);
   });
});
