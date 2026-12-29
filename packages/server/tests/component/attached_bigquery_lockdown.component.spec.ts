// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import { mkdtempSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../src/api";
import { runAsInternalStatement } from "../../src/service/duckdb/duckdb_lockdown";
import { createEnvironmentConnections } from "../../src/test_helpers/environment_connections";

type ApiConnection = components["schemas"]["Connection"];

/**
 * A `duckdb` connection that attaches a BigQuery project, read under
 * Publisher's lockdown against a REAL BigQuery project.
 *
 * The lockdown sets `enable_external_access=false` on every instance it
 * locks. The DuckDB 2.0 build of the `bigquery` extension refuses a BigQuery
 * call while that is false (hafenkran/duckdb-bigquery 5466b5f9) unless it
 * goes through an attachment made before the lock with its credentials bound
 * at ATTACH, from v0.15.0 (hafenkran/duckdb-bigquery#244). This spec fails on
 * v0.14.0 and passes on v0.15.0 and later.
 *
 * Locally, set `BIGQUERY_PUBLIC_DATA_CREDENTIALS` to a key file and
 * `BIGQUERY_PUBLIC_DATA_PROJECT_ID` to its project; the key needs
 * `bigquery.readsessions.create` (results stream over the Storage Read API).
 * Absent those this SKIPS.
 */
const hasPublicDataBigQueryCredentials = () =>
   !!(
      process.env.BIGQUERY_PUBLIC_DATA_CREDENTIALS &&
      process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID
   );

const releases: (() => Promise<void>)[] = [];
afterEach(async () => {
   for (const release of releases.splice(0)) await release();
});

/** A locked `duckdb` connection with project `bq_pub` attached. */
async function lockedConnectionWithBigQuery(): Promise<DuckDBConnection> {
   const serviceAccountKeyJson = await fs.readFile(
      process.env.BIGQUERY_PUBLIC_DATA_CREDENTIALS!,
      "utf-8",
   );
   const environmentPath = mkdtempSync(
      path.join(os.tmpdir(), "attached-bq-lockdown-"),
   );
   const duckdb: ApiConnection = {
      name: "duckdb_bq_locked",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "bq_pub",
               type: "bigquery",
               bigqueryConnection: {
                  defaultProjectId:
                     process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                  serviceAccountKeyJson,
               },
            },
         ],
      },
   };
   const { malloyConnections, releaseConnections } =
      await createEnvironmentConnections([duckdb], environmentPath);
   releases.push(async () => {
      await releaseConnections();
      await fs.rm(environmentPath, { recursive: true, force: true });
   });
   return malloyConnections.get("duckdb_bq_locked") as DuckDBConnection;
}

function rowsOf(result: unknown): Record<string, unknown>[] {
   return (
      Array.isArray(result)
         ? result
         : ((result as { rows?: unknown[] }).rows ?? [])
   ) as Record<string, unknown>[];
}

describe.skipIf(!hasPublicDataBigQueryCredentials())(
   "a duckdb connection's attached BigQuery project under the lockdown, against live BigQuery",
   () => {
      it("reads BigQuery through the approved attachment while external access is off", async () => {
         const connection = await lockedConnectionWithBigQuery();
         const project = process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!;

         // The extension's functions are Publisher's own to call: raw SQL reads
         // the attachment through its tables.
         await expect(
            connection.runSQL(
               "SELECT * FROM bigquery_query('bq_pub', 'SELECT 1 AS answer')",
            ),
         ).rejects.toThrow("bigquery_query");
         const internal = (sql: string) =>
            runAsInternalStatement(sql, () => connection.runSQL(sql));

         // The lockdown is in force, as the extension itself sees it: a call
         // that names the project directly, outside any approved attachment,
         // is refused for external access. Without this the read below would
         // pass on any build. The approval is the attachment's, not the
         // instance's, so this stays refused once the option ships.
         await expect(
            internal(
               `SELECT * FROM bigquery_query('${project.replaceAll("'", "''")}', 'SELECT 1 AS answer')`,
            ),
         ).rejects.toThrow("BigQuery external access is disabled");

         // The attachment answers: a query through it, streamed back over the
         // Storage Read API, billed to the key's project.
         const words = rowsOf(
            await internal(
               "SELECT * FROM bigquery_query('bq_pub', " +
                  "'SELECT word FROM `bigquery-public-data.samples.shakespeare` " +
                  "WHERE corpus = ''hamlet'' ORDER BY word_count DESC, word LIMIT 3')",
            ),
         );
         expect(words).toHaveLength(3);
         expect(words.every((r) => typeof r.word === "string")).toBe(true);
      }, 120_000);
   },
);
