// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import { mkdtempSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { storageDestinationRoot } from "../../src/service/connections/connection_config";
import { buildGeneration } from "../../src/service/materialization/run/materialization_build_session";

/**
 * The passthrough build into a storage destination (an extract's build),
 * its warehouse read against a REAL BigQuery project.
 *
 * What this covers that the unit tests cannot: the unit suite drives
 * {@link buildGeneration} through a hand-rolled session that returns
 * exactly the shape the code expects, so it proves the logic and nothing about
 * the surface. If `bigquery_jobs()`'s columns move, or `bigquery_execute` stops
 * returning `job_id`, or the anonymous result table stops being reachable, every
 * one of those tests still passes and every real build breaks.
 *
 * Reuses the public-data service account and the credential-gating shape of
 * `connection.spec.ts`. The destination is a plain local DuckDB file, so this
 * needs no DuckLake catalog, no Postgres and no object storage — only a BigQuery
 * credential.
 *
 * <b>The service account needs `bigquery.readsessions.create`</b>, and that is a
 * requirement of the passthrough rather than of anything here: it streams its
 * results over the Storage Read API on every path. The untagged case below is the
 * evidence — it uses `bigquery_query()`, the untagged shape, and without that permission it fails identically to the tagged one:
 *
 *     the user does not have 'bigquery.readsessions.create' permission
 *
 * So `roles/bigquery.readSessionUser` (or equivalent) is a standing requirement
 * for materializing ANY BigQuery source into a storage destination, independent
 * of tagging. Worth knowing before reading a failure here as a defect in the
 * split.
 *
 * Locally, set `BIGQUERY_PUBLIC_DATA_CREDENTIALS` to a key file and
 * `BIGQUERY_PUBLIC_DATA_PROJECT_ID` to its project. Absent those this SKIPS —
 * `describe.skipIf`, not an early `return` from a passing test.
 *
 * That distinction is the whole point. This file is under `src/`, so
 * `test:unit` (`bun test ./src`) globs it on every PR and on all three platforms,
 * none of which carry a BigQuery secret. Returning early made those runs report
 * green tests that had asserted nothing, which is worse than no coverage: it
 * reads as coverage. A skip reports as a skip.
 */
const hasPublicDataBigQueryCredentials = () =>
   !!(
      process.env.BIGQUERY_PUBLIC_DATA_CREDENTIALS &&
      process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID
   );

/** A read of a real table, with a unique predicate so BigQuery cannot serve it from cache. */
const buildSQLFor = (nonce: string) =>
   `SELECT word AS who, word_count AS n ` +
   `FROM \`bigquery-public-data.samples.shakespeare\` ` +
   `WHERE word_count > 3 AND corpus != 'nonce_${nonce}' LIMIT 12`;

async function runBuild(
   nonce: string,
   queryMetadata: Record<string, string> | undefined,
) {
   const serviceAccountKeyJson = await fs.readFile(
      process.env.BIGQUERY_PUBLIC_DATA_CREDENTIALS!,
      "utf-8",
   );
   const environmentPath = mkdtempSync(
      path.join(os.tmpdir(), `storage-build-${nonce}-`),
   );
   const physicalTableName = `orders_${nonce}`;
   const result = await buildGeneration({
      destinationName: "lake",
      destinationConnection: { name: "lake", type: "duckdb" } as never,
      sourceConnection: {
         name: "bq_src",
         type: "bigquery",
         bigqueryConnection: {
            serviceAccountKeyJson,
            defaultProjectId: process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
         },
      } as never,
      buildSQL: buildSQLFor(nonce),
      physicalTableName,
      environmentPath,
      queryMetadata,
   });
   return { result, environmentPath, physicalTableName };
}

/** Rows the build actually landed in the destination file. */
async function rowsInDestination(
   environmentPath: string,
   physicalTableName: string,
): Promise<number> {
   // An alias of this build's own, detached after: db-duckdb shares one
   // instance among `:memory:` connections, which outlives this close while
   // another spec holds one open (as in a full run), so a fixed alias would
   // still be attached from the previous check and this ATTACH would collide.
   const alias = `verify_${physicalTableName}`;
   const session = new DuckDBConnection("verify", ":memory:");
   try {
      await session.runSQL(
         `ATTACH '${path.join(storageDestinationRoot(environmentPath), "lake.duckdb")}' AS ${alias} (READ_ONLY)`,
      );
      const raw = await session.runSQL(
         `SELECT count(*) AS n FROM ${alias}."${physicalTableName}"`,
      );
      const rows = (
         Array.isArray(raw) ? raw : ((raw as { rows?: unknown[] }).rows ?? [])
      ) as Record<string, unknown>[];
      return Number(rows[0]?.n);
   } finally {
      await session
         .runSQL(`DETACH DATABASE IF EXISTS ${alias}`)
         .catch(() => {});
      await session.close();
   }
}

describe.skipIf(!hasPublicDataBigQueryCredentials())(
   "a passthrough build into a storage destination against live BigQuery",
   () => {
      it("labels the read, captures its rows, and reports what it cost", async () => {
         const nonce = `lbl${Date.now()}`;
         const { result, environmentPath, physicalTableName } = await runBuild(
            nonce,
            { cred_run: nonce, cred_org: "acme_corp", cred_class: "ops" },
         );

         // The rows are the point: a cost figure from a build that captured
         // nothing would be worse than no figure.
         expect(
            await rowsInDestination(environmentPath, physicalTableName),
         ).toBe(12);
         expect(result.schema.map((c) => c.name)).toEqual(["who", "n"]);

         // The split ran, which is the only way a label reaches the job.
         const cost = result.readCost;
         expect(cost).not.toBeNull();
         expect(cost!.engine).toBe("bigquery");
         expect(cost!.jobId).toBeTruthy();
         // The child job is not in the default listing, so the parent is what an
         // operator needs to reach it.
         expect(cost!.parentJobId).toBeTruthy();

         // Real figures off the real job record — this is the surface a fake
         // session cannot exercise.
         expect(cost!.bytesScanned).toBeGreaterThan(0);
         expect(cost!.bytesBilled).toBeGreaterThan(0);
         // BigQuery's 10MB-per-query floor: a small read bills above what it
         // scanned, which is why these are separate fields.
         expect(cost!.bytesBilled).toBeGreaterThanOrEqual(cost!.bytesScanned!);
         expect(cost!.cacheHit).toBe(false);
      }, 120_000);

      it("leaves an untagged read in the shape it had before, and reports no cost", async () => {
         const nonce = `pln${Date.now()}`;
         const { result, environmentPath, physicalTableName } = await runBuild(
            nonce,
            undefined,
         );

         // Same rows by the older path — the split is not load-bearing for data.
         expect(
            await rowsInDestination(environmentPath, physicalTableName),
         ).toBe(12);
         // No label to carry means no split, and a rows-returning passthrough
         // call hands back no job to account for.
         expect(result.readCost).toBeNull();
      }, 120_000);
   },
);
