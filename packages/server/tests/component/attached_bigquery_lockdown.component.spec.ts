// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import { mkdtempSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../src/api";
import { createEnvironmentConnections } from "../../src/test_helpers/environment_connections";

type ApiConnection = components["schemas"]["Connection"];

/**
 * A `duckdb` connection that attaches a BigQuery project, read under
 * Publisher's lockdown against a REAL BigQuery project.
 *
 * The lockdown sets `enable_external_access=false` on every instance it
 * locks. The DuckDB 2.0 build of the `bigquery` extension refuses every
 * BigQuery call while that is false (hafenkran/duckdb-bigquery 5466b5f9),
 * unless the call goes through an attachment the host approved with
 * `ALLOW_WITH_EXTERNAL_ACCESS_DISABLED` before the lock
 * (hafenkran/duckdb-bigquery#240, #241). This spec fails on an extension
 * release without that option and passes on one with it, with no change
 * here: the attach approves itself, and a release without the option
 * ignores it.
 *
 * Locally, set `BIGQUERY_PUBLIC_DATA_CREDENTIALS` to a key file and
 * `BIGQUERY_PUBLIC_DATA_PROJECT_ID` to its project; the key needs
 * `bigquery.readsessions.create` (results stream over the Storage Read API).
 * Absent those this SKIPS. To try an unreleased extension build, see
 * `src/test_helpers/local_bigquery_extension.ts`.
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

         // The lockdown is in force, as the extension itself sees it: a call
         // that names the project directly, outside any approved attachment,
         // is refused for external access. Without this the read below would
         // pass on any build. The approval is the attachment's, not the
         // instance's, so this stays refused once the option ships.
         await expect(
            connection.runSQL(
               `SELECT * FROM bigquery_query('${project.replaceAll("'", "''")}', 'SELECT 1 AS answer')`,
            ),
         ).rejects.toThrow("BigQuery external access is disabled");

         // The attachment answers: a query through it, streamed back over the
         // Storage Read API, billed to the key's project.
         const words = rowsOf(
            await connection.runSQL(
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
