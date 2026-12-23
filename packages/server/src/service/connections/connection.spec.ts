// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { PooledPostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import sinon from "sinon";
import { components } from "../../api";
import {
   attachDuckLakeReadOnlyIfPresent,
   attachDuckLakeReadWrite,
   buildEnvironmentMalloyConfig,
   buildProxiedSslQuery,
   EnvironmentPooledPostgresConnection,
   isExpiredCredentialError,
   redactLookupFailure,
   redactTestFailure,
   resolveProxiedTls,
   testConnectionConfig,
} from "./connection";
import { buildCloudStorageSecretSQL } from "./cloud_storage_secret";
import { storageSecretScope } from "./types/ducklake_catalog";
import { bigQueryAttachSQL, bigQueryCaBundlePath } from "./types/bigquery";
import { snowflakeAttachSQL } from "./types/snowflake";
import { buildPgConnectionString } from "./postgres_conninfo";
import { countStatements } from "../duckdb/single_select";
import {
   DEFAULT_AZURE_CREDENTIAL_CHAIN,
   DEFAULT_S3_CREDENTIAL_CHAIN,
   resolveCloudStorageCredentials,
} from "./gcs_s3_utils";
import { assembleEnvironmentConnections } from "./connection_config";
import { runInternalSQL } from "../duckdb/duckdb_lockdown";
import { listStorageTables } from "../materialization/run/storage_admin";
import {
   ConnectionPoolExhaustedError,
   internalErrorToHttpError,
   PayloadTooLargeError,
   StorageCatalogNotFoundError,
   UnconfiguredConnectionError,
   UnsupportedCatalogFormatError,
} from "../../errors";
import { logger } from "../../logger";
import { pollUntil } from "../../test_helpers/poll";
import {
   clientPrivatePem,
   closeQuietly,
   startSshServer,
} from "../../test_helpers/ssh_tunnel_harness";
import type { ProxyEndpoint } from "./proxy";
import {
   isStreamingConnection,
   streamSqlWithBudget,
} from "../../controller/stream_helpers";
import {
   startClosingListener,
   type ClosingListener,
} from "../../test_helpers/closing_listener";
import { installSettings } from "../../test_helpers/settings_env";
import { EnvironmentStore } from "../server_root/environment_store";
import { createEnvironmentConnections } from "../../test_helpers/environment_connections";
import { parseEnvironmentName, parsePackageName } from "../core/identity";
import { startedStore } from "../../test_helpers/started_store";
import { sessionBroker } from "../sessions/instance";
import { sessionTotals } from "../../test_helpers/session_totals";

/**
 * {@link createEnvironmentConnections}, released after each case: a DuckDB
 * connection's Postgres attach holds a session of its database in the
 * session broker until its connection closes, so a case that leaves one open
 * would take the next cases' sessions.
 */
const unreleased: (() => Promise<void>)[] = [];
async function createTrackedConnections(
   ...args: Parameters<typeof createEnvironmentConnections>
): ReturnType<typeof createEnvironmentConnections> {
   const created = await createEnvironmentConnections(...args);
   unreleased.push(created.releaseConnections);
   return created;
}
afterEach(async () => {
   // Every set is released, then a release that failed is reported.
   const failures: unknown[] = [];
   for (const release of unreleased.splice(0)) {
      await release().catch((error: unknown) => failures.push(error));
   }
   if (failures.length > 0) {
      throw new AggregateError(failures, "connections were not released");
   }
});

type ApiConnection = components["schemas"]["Connection"];
type AttachedDatabase = components["schemas"]["AttachedDatabase"];

const hasPostgresCredentials = () =>
   !!(
      process.env.POSTGRES_TEST_HOST &&
      process.env.POSTGRES_TEST_USER &&
      process.env.POSTGRES_TEST_PASSWORD
   );

const hasSnowflakeCredentials = () =>
   !!(
      process.env.SNOWFLAKE_TEST_ACCOUNT &&
      process.env.SNOWFLAKE_TEST_USER &&
      process.env.SNOWFLAKE_TEST_PASSWORD &&
      process.env.SNOWFLAKE_TEST_WAREHOUSE
   );

const hasS3Credentials = () =>
   !!(
      process.env.S3_TEST_ACCESS_KEY_ID && process.env.S3_TEST_SECRET_ACCESS_KEY
   );

const hasGCSCredentials = () =>
   !!(process.env.GCS_TEST_KEY_ID && process.env.GCS_TEST_SECRET);

// `BIGQUERY_PUBLIC_DATA_CREDENTIALS` (a service-account key file) and
// `BIGQUERY_PUBLIC_DATA_PROJECT_ID` (its project) are populated by the
// `Setup BigQuery public-data credentials` step in
// `.github/workflows/connection-integration-tests.yml`, and every BigQuery
// case in this file reads them. The attached-dataset cases also need
// `BIGQUERY_TEST_DATASET` / `BIGQUERY_TEST_TABLE`, naming a dataset and table
// in that project, and skip without them.
const hasPublicDataBigQueryCredentials = () =>
   !!(
      process.env.BIGQUERY_PUBLIC_DATA_CREDENTIALS &&
      process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID
   );

const readPublicDataBigQueryServiceAccountJson = async (): Promise<string> =>
   fs.readFile(process.env.BIGQUERY_PUBLIC_DATA_CREDENTIALS!, "utf-8");

describe("connection integration tests", () => {
   const testEnvironmentPath = path.join(
      process.cwd(),
      "test-environment-connections",
   );
   let createdConnections: DuckDBConnection[] = [];

   beforeEach(async () => {
      await fs.mkdir(testEnvironmentPath, { recursive: true });
   });

   afterEach(async () => {
      sinon.restore();

      for (const conn of createdConnections) {
         try {
            await conn.close();
         } catch (error) {
            console.warn("Error closing connection:", error);
         }
      }
      createdConnections = [];

      const maxRetries = 5;
      const delay = 100;
      let lastError: unknown;

      for (let attempt = 0; attempt < maxRetries; attempt++) {
         try {
            await fs.rm(testEnvironmentPath, { recursive: true, force: true });
            return;
         } catch (error) {
            lastError = error;
            const errnoError = error as NodeJS.ErrnoException;
            if (errnoError.code !== "EBUSY") throw error;
            if (attempt < maxRetries - 1) {
               await new Promise((resolve) =>
                  setTimeout(resolve, delay * Math.pow(2, attempt)),
               );
            }
         }
      }

      if ((lastError as NodeJS.ErrnoException).code !== "EBUSY") {
         throw lastError;
      }
   });

   describe("createEnvironmentConnections", () => {
      describe("DuckDB with PostgreSQL attachment", () => {
         it(
            "should create DuckDB connection with attached PostgreSQL database",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const postgresAttachment: AttachedDatabase = {
                  name: "pg_test",
                  type: "postgres",
                  postgresConnection: {
                     host: process.env.POSTGRES_TEST_HOST,
                     port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                     userName: process.env.POSTGRES_TEST_USER!,
                     password: process.env.POSTGRES_TEST_PASSWORD!,
                     databaseName: process.env.POSTGRES_TEST_DATABASE,
                  },
               };

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_with_postgres",
                  type: "duckdb",
                  duckdbConnection: { attachedDatabases: [postgresAttachment] },
               };

               const { malloyConnections, apiConnections } =
                  await createTrackedConnections(
                     [duckdbConnection],
                     testEnvironmentPath,
                  );

               expect(malloyConnections.size).toBe(1);
               expect(apiConnections.length).toBe(1);

               const connection = malloyConnections.get(
                  "duckdb_with_postgres",
               ) as DuckDBConnection;
               expect(connection).toBeDefined();
               createdConnections.push(connection);

               const databases = await connection.runSQL("SHOW DATABASES");
               const dbNames = databases.rows.map(
                  (row) => Object.values(row)[0],
               );
               expect(dbNames).toContain("pg_test");

               const result = await connection.runSQL(
                  "SELECT 1 as test_value FROM information_schema.schemata WHERE catalog_name = 'pg_test' LIMIT 1",
               );
               expect(result.rows).toBeDefined();
            },
            { timeout: 30000 },
         );

         it(
            "should list schemas from attached PostgreSQL database",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_pg_schemas",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "pg_schemas",
                           type: "postgres",
                           postgresConnection: {
                              host: process.env.POSTGRES_TEST_HOST,
                              port: parseInt(
                                 process.env.POSTGRES_TEST_PORT || "5432",
                              ),
                              userName: process.env.POSTGRES_TEST_USER!,
                              password: process.env.POSTGRES_TEST_PASSWORD!,
                              databaseName: process.env.POSTGRES_TEST_DATABASE,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_pg_schemas",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               // listSchemas equivalent
               const result = await connection.runSQL(
                  "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = 'pg_schemas' ORDER BY schema_name",
               );
               expect(result.rows.length).toBeGreaterThan(0);
               const schemaNames = result.rows.map(
                  (row) => Object.values(row)[0] as string,
               );
               expect(schemaNames).toContain("public");
            },
            { timeout: 30000 },
         );

         it(
            "should list tables from attached PostgreSQL database",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_pg_tables",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "pg_tables_db",
                           type: "postgres",
                           postgresConnection: {
                              host: process.env.POSTGRES_TEST_HOST,
                              port: parseInt(
                                 process.env.POSTGRES_TEST_PORT || "5432",
                              ),
                              userName: process.env.POSTGRES_TEST_USER!,
                              password: process.env.POSTGRES_TEST_PASSWORD!,
                              databaseName: process.env.POSTGRES_TEST_DATABASE,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_pg_tables",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               // listTables equivalent
               const result = await connection.runSQL(`
                  SELECT table_schema, table_name, table_type
                  FROM information_schema.tables
                  WHERE table_catalog = 'pg_tables_db'
                    AND table_schema NOT IN ('pg_catalog', 'information_schema')
                  ORDER BY table_schema, table_name
               `);
               expect(result.rows).toBeDefined();
            },
            { timeout: 30000 },
         );

         it(
            "refuses reading the attached PostgreSQL database's own information_schema",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_pg_cols",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "pg_cols",
                           type: "postgres",
                           postgresConnection: {
                              host: process.env.POSTGRES_TEST_HOST,
                              port: parseInt(
                                 process.env.POSTGRES_TEST_PORT || "5432",
                              ),
                              userName: process.env.POSTGRES_TEST_USER!,
                              password: process.env.POSTGRES_TEST_PASSWORD!,
                              databaseName: process.env.POSTGRES_TEST_DATABASE,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_pg_cols",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               // The attached database's own system schemas are not
               // readable from caller SQL; only its tables are.
               await expect(
                  connection.runSQL(`
                     SELECT column_name, data_type, is_nullable
                     FROM pg_cols.information_schema.columns
                     WHERE table_schema = 'information_schema'
                       AND table_name = 'tables'
                  `),
               ).rejects.toThrow("pg_cols.information_schema");
            },
            { timeout: 30000 },
         );

         it(
            "should handle PostgreSQL connection string format",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const connectionString = `host=${process.env.POSTGRES_TEST_HOST} port=${process.env.POSTGRES_TEST_PORT || "5432"} dbname=${process.env.POSTGRES_TEST_DATABASE} user=${process.env.POSTGRES_TEST_USER} password=${process.env.POSTGRES_TEST_PASSWORD}`;

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_pg_string",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "pg_conn_string",
                           type: "postgres",
                           postgresConnection: { connectionString },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_pg_string",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               const databases = await connection.runSQL("SHOW DATABASES");
               const dbNames = databases.rows.map(
                  (row) => Object.values(row)[0],
               );
               expect(dbNames).toContain("pg_conn_string");
            },
            { timeout: 30000 },
         );
      });

      describe("DuckDB with BigQuery attachment", () => {
         it(
            "should create DuckDB connection with attached BigQuery database",
            async () => {
               if (!hasPublicDataBigQueryCredentials()) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS or BIGQUERY_PUBLIC_DATA_PROJECT_ID not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_with_bigquery",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "bq_test",
                           type: "bigquery",
                           bigqueryConnection: {
                              defaultProjectId:
                                 process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                              serviceAccountKeyJson: serviceAccountJson,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_with_bigquery",
               ) as DuckDBConnection;
               expect(connection).toBeDefined();
               createdConnections.push(connection);

               const databases = await connection.runSQL("SHOW DATABASES");
               const dbNames = databases.rows.map(
                  (row) => Object.values(row)[0],
               );
               expect(dbNames).toContain("bq_test");
            },
            { timeout: 60000 },
         );

         it(
            "should list datasets (schemas) from attached BigQuery database",
            async () => {
               if (
                  !hasPublicDataBigQueryCredentials() ||
                  !process.env.BIGQUERY_TEST_DATASET
               ) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS, BIGQUERY_PUBLIC_DATA_PROJECT_ID, or BIGQUERY_TEST_DATASET not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_bq_schemas",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "bq_schemas",
                           type: "bigquery",
                           bigqueryConnection: {
                              defaultProjectId:
                                 process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                              serviceAccountKeyJson: serviceAccountJson,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_bq_schemas",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               const result = await connection.runSQL(
                  "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = 'bq_schemas'",
               );
               expect(result.rows.length).toBeGreaterThan(0);
               const datasetNames = result.rows.map(
                  (row) => Object.values(row)[0] as string,
               );
               expect(datasetNames).toContain(
                  process.env.BIGQUERY_TEST_DATASET!,
               );
            },
            { timeout: 60000 },
         );

         it(
            "should list tables from attached BigQuery dataset",
            async () => {
               if (
                  !hasPublicDataBigQueryCredentials() ||
                  !process.env.BIGQUERY_TEST_DATASET
               ) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS, BIGQUERY_PUBLIC_DATA_PROJECT_ID, or BIGQUERY_TEST_DATASET not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_bq_tables",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "bq_tables",
                           type: "bigquery",
                           bigqueryConnection: {
                              defaultProjectId:
                                 process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                              serviceAccountKeyJson: serviceAccountJson,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_bq_tables",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               const result = await connection.runSQL(`
                  SELECT table_name, table_type
                  FROM bq_tables.${process.env.BIGQUERY_TEST_DATASET!}.INFORMATION_SCHEMA.TABLES
                  ORDER BY table_name
               `);
               expect(result.rows.length).toBeGreaterThan(0);
            },
            { timeout: 60000 },
         );

         it(
            "should get table columns from attached BigQuery table",
            async () => {
               if (
                  !hasPublicDataBigQueryCredentials() ||
                  !process.env.BIGQUERY_TEST_TABLE
               ) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS, BIGQUERY_PUBLIC_DATA_PROJECT_ID, or BIGQUERY_TEST_TABLE not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();
               const [dataset, table] =
                  process.env.BIGQUERY_TEST_TABLE!.split(".");

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_bq_cols",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "bq_cols",
                           type: "bigquery",
                           bigqueryConnection: {
                              defaultProjectId:
                                 process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                              serviceAccountKeyJson: serviceAccountJson,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_bq_cols",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               // getTable equivalent — fetch column metadata
               const result = await connection.runSQL(`
                  SELECT column_name, data_type, is_nullable
                  FROM bq_cols.${dataset}.INFORMATION_SCHEMA.COLUMNS
                  WHERE table_name = '${table}'
                  ORDER BY ordinal_position
               `);
               expect(result.rows.length).toBeGreaterThan(0);
            },
            { timeout: 60000 },
         );

         it(
            "should query data from attached BigQuery table",
            async () => {
               if (
                  !hasPublicDataBigQueryCredentials() ||
                  !process.env.BIGQUERY_TEST_TABLE
               ) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS, BIGQUERY_PUBLIC_DATA_PROJECT_ID, or BIGQUERY_TEST_TABLE not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_bq_query",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "bq_query",
                           type: "bigquery",
                           bigqueryConnection: {
                              defaultProjectId:
                                 process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                              serviceAccountKeyJson: serviceAccountJson,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_bq_query",
               ) as DuckDBConnection;
               createdConnections.push(connection);

               const result = await connection.runSQL(
                  `SELECT * FROM bq_query.${process.env.BIGQUERY_TEST_TABLE!} LIMIT 1`,
               );
               expect(result.rows).toBeDefined();
               expect(result.rows.length).toBeGreaterThan(0);
            },
            { timeout: 60000 },
         );

         it(
            "should validate BigQuery service account key format",
            async () => {
               await expect(
                  createTrackedConnections(
                     [
                        {
                           name: "duckdb_bq_invalid",
                           type: "duckdb",
                           duckdbConnection: {
                              attachedDatabases: [
                                 {
                                    name: "bq_invalid",
                                    type: "bigquery",
                                    bigqueryConnection: {
                                       defaultProjectId: "test-environment",
                                       serviceAccountKeyJson: JSON.stringify({
                                          invalid: "key",
                                       }),
                                    },
                                 },
                              ],
                           },
                        },
                     ],
                     testEnvironmentPath,
                  ),
               ).rejects.toThrow(/Invalid service account key/);
            },
            { timeout: 30000 },
         );
      });

      describe("BigQuery direct connection (public-data)", () => {
         // Single end-to-end check that a real `bigquery`-typed
         // connection authenticated by the BIGQUERY_PUBLIC_DATA_SA
         // service account can actually round-trip a query against
         // bigquery-public-data. Skips locally if the creds aren't
         // set; runs in CI under .github/workflows/connection-integration-tests.yml.
         //
         // Picked `samples.shakespeare` because (a) it's tiny (~6 MB
         // / ~165k rows) so the BigQuery byte-scanned cost is well
         // under the 1 TB/month free tier even across many PR runs,
         // (b) it's a long-stable public table so the assertion stays
         // valid across years of reruns. If this assertion ever fails
         // the cause is almost certainly auth, not data drift.
         it(
            "should query bigquery-public-data via real BigQuery connection",
            async () => {
               if (!hasPublicDataBigQueryCredentials()) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS or BIGQUERY_PUBLIC_DATA_PROJECT_ID not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();

               const bqConnection: ApiConnection = {
                  name: "bq_public_data",
                  type: "bigquery",
                  bigqueryConnection: {
                     // Billing/auth project (the SA's own project_id);
                     // the queried tables live in bigquery-public-data
                     // and are referenced explicitly in the SQL below.
                     defaultProjectId:
                        process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                     serviceAccountKeyJson: serviceAccountJson,
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [bqConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get("bq_public_data");
               expect(connection).toBeDefined();

               try {
                  const result = await connection!.runSQL(
                     "SELECT COUNT(*) AS row_count FROM `bigquery-public-data.samples.shakespeare`",
                  );
                  expect(result.rows.length).toBe(1);
                  // Shakespeare has ~165k rows; bound on both sides so
                  // we catch both "auth succeeded but query returned
                  // nothing" and "got a confusingly large value" failure
                  // modes, while staying tolerant of any minor row-count
                  // jitter Google might introduce.
                  const row = result.rows[0] as Record<string, unknown>;
                  const rowCount = Number(row.row_count);
                  expect(rowCount).toBeGreaterThan(100_000);
                  expect(rowCount).toBeLessThan(200_000);
               } finally {
                  // BigQuery driver holds an HTTP/2 client + auth refresh
                  // state; close it explicitly so we don't leak across
                  // the rest of the test run. (createdConnections is
                  // typed for DuckDBConnection, so we can't use the
                  // shared cleanup array here.)
                  await connection?.close();
               }
            },
            { timeout: 60000 },
         );
      });

      describe("BigQuery package end-to-end (bq-hackernews)", () => {
         // Step 2 of Sagar's bun-setup-fixes ask: not just "does the
         // BigQuery driver round-trip a SQL query" (the previous
         // describe block covers that), but "does the publisher's
         // package-loading path successfully use the BigQuery
         // connection on behalf of a Malloy package."
         //
         // Mechanism: stand up a real EnvironmentStore against a
         // temp publisher.config.json that declares both the BQ
         // connection (with the BIGQUERY_PUBLIC_DATA_SA injected via
         // serviceAccountKeyJson) AND the bq-hackernews package
         // (loaded from credibledata/malloy-samples on GitHub).
         // EnvironmentStore.initialize then: clones the malloy-samples
         // repo, extracts the bigquery-hackernews subdirectory, parses
         // the package's Malloy models, and — crucially — introspects
         // their BigQuery table schemas during model compilation. A
         // successful Package.listModels() call therefore proves the
         // entire package-uses-connection path, not just the bare
         // driver auth.
         //
         // Cost: ~50 MB git clone (one time per test run since
         // publisher_data lives under testEnvironmentPath which the
         // afterEach cleans up) + ~6 MB BQ schema scan. Both well
         // under any meaningful free-tier limit. Test budget: 3 min
         // (clone is ~30-60s on GH runners; compile is ~10s).
         it(
            "should load bq-hackernews package and compile its models via real BQ",
            async () => {
               if (!hasPublicDataBigQueryCredentials()) {
                  console.log(
                     "Skipping: BIGQUERY_PUBLIC_DATA_CREDENTIALS or BIGQUERY_PUBLIC_DATA_PROJECT_ID not configured",
                  );
                  return;
               }

               const serviceAccountJson =
                  await readPublicDataBigQueryServiceAccountJson();

               // Each test gets its own serverRoot so publisher_data
               // doesn't leak across tests; afterEach removes
               // testEnvironmentPath which carries the whole tree
               // away.
               const tempServerRoot = path.join(
                  testEnvironmentPath,
                  "bq-hackernews-pkg-test",
               );
               await fs.mkdir(tempServerRoot, { recursive: true });

               const config = {
                  frozenConfig: false,
                  environments: [
                     {
                        name: "malloy-samples",
                        packages: [
                           {
                              name: "bigquery-hackernews",
                              location:
                                 "https://github.com/credibledata/malloy-samples/tree/main/bigquery-hackernews",
                           },
                        ],
                        connections: [
                           {
                              name: "bigquery",
                              type: "bigquery",
                              bigqueryConnection: {
                                 defaultProjectId:
                                    process.env
                                       .BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                                 serviceAccountKeyJson: serviceAccountJson,
                              },
                           },
                        ],
                     },
                  ],
               };
               await fs.writeFile(
                  path.join(tempServerRoot, "publisher.config.json"),
                  JSON.stringify(config),
               );

               // Force the load-from-config init path. Without this,
               // EnvironmentStore.initialize() takes the load-from-DB
               // branch and only falls back to config when the DB is
               // empty (which it is here, by construction, but relying
               // on that is brittle if the test pattern is reused).
               //
               // SAFETY PRECONDITION: this flag is the SAME one users
               // opt into via `--init` / `start:init` to wipe persisted
               // storage and re-initialize from config (see CLAUDE.md
               // and `environment_store.ts:158`). It is destructive on
               // a real serverRoot. We only set it here because
               // `tempServerRoot` is a freshly-created empty directory
               // (path.join(testEnvironmentPath, "bq-hackernews-pkg-test")
               // mkdir'd ~20 lines above), so there is nothing to wipe.
               // DO NOT copy this pattern into a test that points
               // EnvironmentStore at a non-empty or shared serverRoot
               // — it will delete state.
               const { restore } = installSettings({
                  env: { INITIALIZE_STORAGE: "true" },
                  cwd: tempServerRoot,
               });

               try {
                  const envStore = startedStore(
                     new EnvironmentStore(tempServerRoot),
                  );
                  await envStore.finishedInitialization;

                  // initialize() swallows top-level errors and just calls
                  // markNotReady(), so finishedInitialization always resolves
                  // regardless of success; operationalState is what says it
                  // succeeded. It does NOT imply every configured environment
                  // and package loaded: a load failure is skipped and still
                  // reports "serving", which is why loadErrors exists. Assert
                  // on both, and on the package list below.
                  const status = await envStore.getStatus();
                  expect(status.operationalState).toBe("serving");
                  expect(status.loadErrors).toBeUndefined();

                  const env = await envStore.getEnvironment(
                     parseEnvironmentName("malloy-samples"),
                  );
                  const apiPackages = await env.listPackages();
                  expect(apiPackages.map((p) => p.name)).toContain(
                     "bigquery-hackernews",
                  );

                  const apiConnections = env.listApiConnections();
                  expect(apiConnections.map((c) => c.name)).toContain(
                     "bigquery",
                  );

                  // The actual integration assertion. Package.listModels()
                  // collects compile errors per-model and returns ALL
                  // models in the result (with `error` populated on
                  // failures) — so models.length>0 alone would pass even
                  // if every BQ schema introspection failed. Filter for
                  // models that compiled cleanly: at least one is the
                  // real proof that BQ-on-behalf-of-a-package works.
                  const pkg = await env.getPackage(
                     parsePackageName("bigquery-hackernews"),
                  );
                  const models = await pkg.listModels();
                  const okModels = models.filter((m) => !m.error);
                  if (okModels.length === 0) {
                     console.error(
                        "All bq-hackernews model compilations failed:",
                        models.map((m) => `${m.path}: ${m.error}`),
                     );
                  }
                  expect(okModels.length).toBeGreaterThan(0);
               } finally {
                  restore();
               }
            },
            { timeout: 180000 },
         );
      });

      describe("DuckDB with Snowflake attachment", () => {
         it(
            "should create DuckDB connection with attached Snowflake database",
            async () => {
               if (!hasSnowflakeCredentials()) {
                  console.log("Skipping: Snowflake credentials not configured");
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_with_snowflake",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "sf_test",
                           type: "snowflake",
                           snowflakeConnection: {
                              account: process.env.SNOWFLAKE_TEST_ACCOUNT!,
                              username: process.env.SNOWFLAKE_TEST_USER!,
                              password: process.env.SNOWFLAKE_TEST_PASSWORD!,
                              warehouse: process.env.SNOWFLAKE_TEST_WAREHOUSE!,
                              database: process.env.SNOWFLAKE_TEST_DATABASE,
                              schema: process.env.SNOWFLAKE_TEST_SCHEMA,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_with_snowflake",
               ) as DuckDBConnection;
               expect(connection).toBeDefined();
               createdConnections.push(connection);

               const databases = await connection.runSQL("SHOW DATABASES");
               const dbNames = databases.rows.map(
                  (row) => Object.values(row)[0],
               );
               expect(dbNames).toContain("sf_test");

               const result = await connection.runSQL(
                  "SELECT * FROM snowflake_query('SELECT 1 as test', 'sf_test_secret')",
               );
               expect(result.rows).toBeDefined();
            },
            { timeout: 30000 },
         );

         it("should validate required Snowflake fields", async () => {
            await expect(
               createTrackedConnections(
                  [
                     {
                        name: "duckdb_sf_incomplete",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [
                              {
                                 name: "sf_incomplete",
                                 type: "snowflake",
                                 snowflakeConnection: {
                                    account: "test-account",
                                    username: "test-user",
                                 },
                              },
                           ],
                        },
                     },
                  ],
                  testEnvironmentPath,
               ),
            ).rejects.toThrow(/required/);
         });
      });

      describe("DuckDB with S3 attachment", () => {
         it(
            "should create DuckDB connection with S3 configuration",
            async () => {
               if (!hasS3Credentials()) {
                  console.log("Skipping: S3 credentials not configured");
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_with_s3",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "s3_test",
                           type: "s3",
                           s3Connection: {
                              accessKeyId: process.env.S3_TEST_ACCESS_KEY_ID!,
                              secretAccessKey:
                                 process.env.S3_TEST_SECRET_ACCESS_KEY!,
                              region: process.env.S3_TEST_REGION || "us-east-1",
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_with_s3",
               ) as DuckDBConnection;
               expect(connection).toBeDefined();
               createdConnections.push(connection);

               const secrets = await runInternalSQL(
                  connection,
                  "SELECT name FROM duckdb_secrets()",
               );
               const secretNames = secrets.rows.map(
                  (row) => Object.values(row)[0],
               );
               expect(
                  secretNames.some((name) => String(name).includes("s3")),
               ).toBe(true);
            },
            { timeout: 30000 },
         );

         it(
            "should handle S3 with custom endpoint",
            async () => {
               if (!hasS3Credentials()) {
                  console.log("Skipping: S3 credentials not configured");
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_s3_custom",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "s3_custom",
                           type: "s3",
                           s3Connection: {
                              accessKeyId: process.env.S3_TEST_ACCESS_KEY_ID!,
                              secretAccessKey:
                                 process.env.S3_TEST_SECRET_ACCESS_KEY!,
                              region: "us-east-1",
                              endpoint: "https://s3.custom-endpoint.com",
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_s3_custom",
               ) as DuckDBConnection;
               createdConnections.push(connection);
               expect(connection).toBeDefined();
            },
            { timeout: 30000 },
         );
      });

      describe("DuckDB with GCS attachment", () => {
         it(
            "should create DuckDB connection with GCS configuration",
            async () => {
               if (!hasGCSCredentials()) {
                  console.log("Skipping: GCS credentials not configured");
                  return;
               }

               const duckdbConnection: ApiConnection = {
                  name: "duckdb_with_gcs",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "gcs_test",
                           type: "gcs",
                           gcsConnection: {
                              keyId: process.env.GCS_TEST_KEY_ID!,
                              secret: process.env.GCS_TEST_SECRET!,
                           },
                        },
                     ],
                  },
               };

               const { malloyConnections } = await createTrackedConnections(
                  [duckdbConnection],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_with_gcs",
               ) as DuckDBConnection;
               expect(connection).toBeDefined();
               createdConnections.push(connection);

               const secrets = await runInternalSQL(
                  connection,
                  "SELECT name FROM duckdb_secrets()",
               );
               const secretNames = secrets.rows.map(
                  (row) => Object.values(row)[0],
               );
               expect(
                  secretNames.some((name) => String(name).includes("gcs")),
               ).toBe(true);
            },
            { timeout: 30000 },
         );
      });

      describe("DuckDB with multiple attachments", () => {
         it(
            "should attach multiple databases to single DuckDB connection",
            async () => {
               const attachments: AttachedDatabase[] = [];

               if (hasPostgresCredentials()) {
                  attachments.push({
                     name: "pg_multi",
                     type: "postgres",
                     postgresConnection: {
                        host: process.env.POSTGRES_TEST_HOST,
                        port: parseInt(
                           process.env.POSTGRES_TEST_PORT || "5432",
                        ),
                        userName: process.env.POSTGRES_TEST_USER!,
                        password: process.env.POSTGRES_TEST_PASSWORD!,
                        databaseName: process.env.POSTGRES_TEST_DATABASE,
                     },
                  });
               }

               if (hasPublicDataBigQueryCredentials()) {
                  const serviceAccountJson =
                     await readPublicDataBigQueryServiceAccountJson();
                  attachments.push({
                     name: "bq_multi",
                     type: "bigquery",
                     bigqueryConnection: {
                        defaultProjectId:
                           process.env.BIGQUERY_PUBLIC_DATA_PROJECT_ID!,
                        serviceAccountKeyJson: serviceAccountJson,
                     },
                  });
               }

               if (hasS3Credentials()) {
                  attachments.push({
                     name: "s3_multi",
                     type: "s3",
                     s3Connection: {
                        accessKeyId: process.env.S3_TEST_ACCESS_KEY_ID!,
                        secretAccessKey: process.env.S3_TEST_SECRET_ACCESS_KEY!,
                        region: process.env.S3_TEST_REGION || "us-east-1",
                     },
                  });
               }

               if (attachments.length === 0) {
                  console.log("Skipping: No database credentials configured");
                  return;
               }

               const { malloyConnections } = await createTrackedConnections(
                  [
                     {
                        name: "duckdb_multi",
                        type: "duckdb",
                        duckdbConnection: { attachedDatabases: attachments },
                     },
                  ],
                  testEnvironmentPath,
               );

               const connection = malloyConnections.get(
                  "duckdb_multi",
               ) as DuckDBConnection;
               expect(connection).toBeDefined();
               createdConnections.push(connection);

               const databases = await connection.runSQL("SHOW DATABASES");
               const dbNames = databases.rows.map(
                  (row) => Object.values(row)[0],
               );
               attachments.forEach((attachment) => {
                  expect(dbNames).toContain(attachment.name!);
               });
            },
            { timeout: 60000 },
         );
      });

      describe("error handling", () => {
         describe("DuckLake connection type", () => {
            it(
               "should create DuckLake connection",
               async () => {
                  if (!hasPostgresCredentials() || !hasS3Credentials()) {
                     console.log(
                        "Skipping: PostgreSQL and S3 credentials not configured",
                     );
                     return;
                  }

                  const { malloyConnections } = await createTrackedConnections(
                     [
                        {
                           name: "ducklake_test",
                           type: "ducklake",
                           ducklakeConnection: {
                              catalog: {
                                 postgresConnection: {
                                    host: process.env.POSTGRES_TEST_HOST,
                                    port: parseInt(
                                       process.env.POSTGRES_TEST_PORT || "5432",
                                    ),
                                    userName: process.env.POSTGRES_TEST_USER!,
                                    password:
                                       process.env.POSTGRES_TEST_PASSWORD!,
                                    databaseName:
                                       process.env.POSTGRES_TEST_DATABASE,
                                 },
                              },
                              storage: {
                                 bucketUrl:
                                    process.env.S3_TEST_BUCKET_URL ||
                                    "s3://test-bucket",
                                 s3Connection: {
                                    accessKeyId:
                                       process.env.S3_TEST_ACCESS_KEY_ID!,
                                    secretAccessKey:
                                       process.env.S3_TEST_SECRET_ACCESS_KEY!,
                                 },
                              },
                           },
                        },
                     ],
                     testEnvironmentPath,
                  );

                  const connection = malloyConnections.get(
                     "ducklake_test",
                  ) as DuckDBConnection;
                  createdConnections.push(connection);
                  expect(connection).toBeDefined();

                  // Verify DuckLake database is attached
                  const databases = await connection.runSQL("SHOW DATABASES");
                  const dbNames = databases.rows.map(
                     (row) => Object.values(row)[0],
                  );
                  expect(dbNames).toContain("ducklake_test");
               },
               { timeout: 30000 },
            );

            it("should throw error if DuckLake catalog connection is missing", async () => {
               await expect(
                  createTrackedConnections(
                     [
                        {
                           name: "ducklake_no_catalog",
                           type: "ducklake",
                           ducklakeConnection: {
                              storage: {
                                 bucketUrl: "s3://test-bucket",
                                 s3Connection: {
                                    accessKeyId: "test",
                                    secretAccessKey: "test",
                                 },
                              },
                           },
                        } as ApiConnection,
                     ],
                     testEnvironmentPath,
                  ),
               ).rejects.toThrow(
                  /PostgreSQL connection configuration is required/,
               );
            });

            it("should throw error if DuckLake connection config is missing", async () => {
               await expect(
                  createTrackedConnections(
                     [
                        {
                           name: "ducklake_missing_config",
                           type: "ducklake",
                        },
                     ],
                     testEnvironmentPath,
                  ),
               ).rejects.toThrow(
                  /DuckLake connection configuration is missing/,
               );
            });

            // ── catalog.metadataSchema ──────────────────────────────────────
            //
            // Several independent DuckLake catalogs may share ONE catalog
            // database when each attaches its own metadata schema. These use a
            // LOCAL directory as DATA_PATH rather than S3/GCS, so they need only
            // the Postgres service and are not skipped for want of object-store
            // credentials.
            describe("catalog.metadataSchema", () => {
               const pgCatalog = () => ({
                  host: process.env.POSTGRES_TEST_HOST,
                  port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                  userName: process.env.POSTGRES_TEST_USER!,
                  password: process.env.POSTGRES_TEST_PASSWORD!,
                  databaseName: process.env.POSTGRES_TEST_DATABASE,
               });

               const pgConnString = () => {
                  const pg = pgCatalog();
                  return (
                     `host=${pg.host} port=${pg.port} user=${pg.userName} ` +
                     `password=${pg.password}` +
                     (pg.databaseName ? ` dbname=${pg.databaseName}` : "")
                  );
               };

               // A unique schema per test AND per run: the catalog database is
               // shared across the specs in this file, and (locally) across runs,
               // so a fixed name would let one test observe another's metadata.
               const runId = Math.random().toString(36).slice(2, 8);
               let schemaSeq = 0;
               const createdSchemas: string[] = [];
               const uniqueSchema = (label: string) => {
                  const schema = `dl_meta_${label}_${runId}_${++schemaSeq}`;
                  createdSchemas.push(schema);
                  return schema;
               };

               // Leave the catalog database as we found it. These schemas are
               // created by DuckLake inside a database shared with the other
               // specs in this file, and enough of them makes a sibling test's
               // schema enumeration miss `public`.
               afterAll(async () => {
                  if (
                     !hasPostgresCredentials() ||
                     createdSchemas.length === 0
                  ) {
                     return;
                  }
                  const workDir = await fs.mkdtemp(
                     path.join(os.tmpdir(), "dl-cleanup-"),
                  );
                  const conn = new DuckDBConnection(
                     "dl_cleanup",
                     ":memory:",
                     workDir,
                  );
                  try {
                     await conn.runSQL(`INSTALL postgres`);
                     await conn.runSQL(`LOAD postgres`);
                     await conn.runSQL(
                        `ATTACH '${pgConnString()}' AS cleanup (TYPE postgres);`,
                     );
                     for (const schema of createdSchemas) {
                        // Quoted, because at least one test registers a mixed-case
                        // schema and an unquoted identifier would not match it. And
                        // reported rather than swallowed: a silently failing drop
                        // leaks one schema per run into the shared catalog database,
                        // which is the accumulation this hook exists to prevent.
                        await conn
                           .runSQL(`DROP SCHEMA cleanup."${schema}" CASCADE;`)
                           .catch((error: unknown) =>
                              console.warn(
                                 `Failed to drop test schema "${schema}":`,
                                 error,
                              ),
                           );
                     }
                  } catch (error) {
                     console.warn("DuckLake schema cleanup failed:", error);
                  } finally {
                     await conn.close().catch(() => undefined);
                  }
               });

               const duckLakeConfig = async (
                  name: string,
                  metadataSchema?: string,
               ) => {
                  const dataDir = path.join(
                     testEnvironmentPath,
                     `${name}_data`,
                  );
                  await fs.mkdir(dataDir, { recursive: true });
                  return {
                     catalog: {
                        postgresConnection: pgCatalog(),
                        ...(metadataSchema ? { metadataSchema } : {}),
                     },
                     storage: { bucketUrl: `${dataDir}/` },
                  } as components["schemas"]["DucklakeConnection"];
               };

               // Bootstrap a catalog the way a BUILD does — a read-WRITE attach.
               // The read-only serve attach cannot create one ("creating a new
               // DuckLake is explicitly disabled"), so anything exercising the
               // serve path needs this first. Also the natural place to assert
               // that the build path carries METADATA_SCHEMA.
               const bootstrapCatalog = async (
                  dbName: string,
                  cfg: components["schemas"]["DucklakeConnection"],
               ): Promise<DuckDBConnection> => {
                  const workDir = await fs.mkdtemp(
                     path.join(os.tmpdir(), `dl-boot-${dbName}-`),
                  );
                  const conn = new DuckDBConnection(
                     `bootstrap_${dbName}`,
                     ":memory:",
                     workDir,
                  );
                  createdConnections.push(conn);
                  await attachDuckLakeReadWrite(conn, dbName, cfg);
                  return conn;
               };

               const connect = async (defs: ApiConnection[]) => {
                  const { malloyConnections } = await createTrackedConnections(
                     defs,
                     testEnvironmentPath,
                  );
                  const out = new Map<string, DuckDBConnection>();
                  for (const def of defs) {
                     const c = malloyConnections.get(
                        def.name!,
                     ) as DuckDBConnection;
                     createdConnections.push(c);
                     out.set(def.name!, c);
                  }
                  return out;
               };

               const firstValue = (rows: Record<string, unknown>[]) =>
                  Number(Object.values(rows[0])[0]);

               it(
                  "puts DuckLake metadata in the configured schema, creating it",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     const schema = uniqueSchema("lands");
                     const cfg = await duckLakeConfig("dl_lands", schema);
                     const c = await bootstrapCatalog("dl_lands", cfg);
                     await c.runSQL(
                        `CREATE OR REPLACE TABLE dl_lands.t AS SELECT 1 AS x`,
                     );

                     // Read the catalog database directly: the ducklake_*
                     // bookkeeping tables must be in `schema`, which DuckLake
                     // created on attach (this test never created the schema).
                     await c.runSQL(
                        `ATTACH '${pgConnString()}' AS insp (TYPE postgres, READ_ONLY);`,
                     );
                     const found = await c.runSQL(
                        `SELECT count(*) AS n FROM insp.${schema}.ducklake_metadata;`,
                     );
                     expect(firstValue(found.rows)).toBeGreaterThan(0);
                  },
                  { timeout: 60000 },
               );

               it(
                  "isolates two catalogs sharing one catalog database",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     const a = await bootstrapCatalog(
                        "dl_a",
                        await duckLakeConfig("dl_a", uniqueSchema("a")),
                     );
                     const b = await bootstrapCatalog(
                        "dl_b",
                        await duckLakeConfig("dl_b", uniqueSchema("b")),
                     );

                     await a.runSQL(
                        `CREATE OR REPLACE TABLE dl_a.only_in_a AS SELECT 1`,
                     );
                     await b.runSQL(
                        `CREATE OR REPLACE TABLE dl_b.only_in_b AS SELECT 2`,
                     );

                     const tablesOf = async (
                        conn: DuckDBConnection,
                        db: string,
                     ) => {
                        const r = await conn.runSQL(
                           `SELECT table_name FROM duckdb_tables() WHERE database_name = '${db}';`,
                        );
                        return r.rows.map((row) => Object.values(row)[0]);
                     };

                     // Each catalog sees its own table and NOT the other's —
                     // the whole point of a per-catalog metadata schema. Both
                     // live in ONE catalog database.
                     expect(await tablesOf(a, "dl_a")).toEqual(["only_in_a"]);
                     expect(await tablesOf(b, "dl_b")).toEqual(["only_in_b"]);
                  },
                  { timeout: 60000 },
               );

               it(
                  "serves read-only from a catalog in a non-default schema",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     // The read-only serve attach must pass METADATA_SCHEMA too:
                     // without it the attach looks in the catalog's default
                     // schema, finds nothing, and fails outright, because a
                     // read-only attach may not create a catalog.
                     const schema = uniqueSchema("serve");
                     const cfg = await duckLakeConfig("dl_serve", schema);
                     const boot = await bootstrapCatalog("dl_serve", cfg);
                     await boot.runSQL(
                        `CREATE OR REPLACE TABLE dl_serve.t AS SELECT 7 AS x`,
                     );

                     const conns = await connect([
                        {
                           name: "dl_serve",
                           type: "ducklake",
                           ducklakeConnection: cfg,
                        } as ApiConnection,
                     ]);
                     const served = conns.get("dl_serve")!;
                     const r = await served.runSQL(`SELECT x FROM dl_serve.t;`);
                     expect(firstValue(r.rows)).toBe(7);
                  },
                  { timeout: 60000 },
               );

               it(
                  "keeps the catalog-format preflight working for a non-default schema",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     // The preflight reads `ducklake_metadata`, which lives in
                     // the configured schema. Read unqualified it would MISS,
                     // and the preflight fails SOFT (logs and returns) — so the
                     // range check would silently stop protecting exactly the
                     // catalogs setting this option. Poisoning the recorded
                     // version proves the read resolves: an unqualified read
                     // finds nothing and so raises nothing.
                     const schema = uniqueSchema("preflight");
                     const cfg = await duckLakeConfig("dl_pf", schema);
                     const boot = await bootstrapCatalog("dl_pf", cfg);
                     await boot.runSQL(
                        `ATTACH '${pgConnString()}' AS poison (TYPE postgres);`,
                     );
                     await boot.runSQL(
                        `UPDATE poison.${schema}.ducklake_metadata ` +
                           `SET value = '9999.0' WHERE key = 'version';`,
                     );

                     // A fresh attach of the same catalog must now refuse with
                     // the clean typed range error rather than proceeding.
                     let err: unknown;
                     try {
                        await bootstrapCatalog("dl_pf_again", cfg);
                     } catch (e) {
                        err = e;
                     }
                     // The TYPE matters: converting a deep DuckDB failure into
                     // this typed refusal is the preflight's whole job, so a
                     // message match alone could not tell the two apart.
                     expect(err).toBeInstanceOf(UnsupportedCatalogFormatError);
                     // And it must be THIS catalog's poisoned format. Asserting
                     // the value keeps the test honest if some other schema in
                     // the shared catalog database holds a valid catalog: an
                     // unqualified read would report that one's format instead,
                     // which is exactly the bug being guarded against.
                     expect((err as Error).message).toContain("9999.0");
                  },
                  { timeout: 60000 },
               );

               it(
                  "round-trips a mixed-case metadataSchema through the preflight",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     // The validator accepts mixed case but nothing exercised it, so
                     // this covers the create -> preflight -> attach round-trip for
                     // such a name. Honest scope: it does NOT discriminate on the
                     // preflight's identifier quoting — measured, unquoted resolves
                     // too, because DuckDB matches identifiers case-insensitively.
                     // Poisoning the version is what proves the preflight read THIS
                     // catalog's metadata rather than missing silently.
                     const schema = `DlMixedCase_${runId}`;
                     createdSchemas.push(schema);
                     const cfg = await duckLakeConfig("dl_mixed", schema);
                     const boot = await bootstrapCatalog("dl_mixed", cfg);
                     await boot.runSQL(
                        `ATTACH '${pgConnString()}' AS poison_mixed (TYPE postgres);`,
                     );
                     await boot.runSQL(
                        `UPDATE poison_mixed."${schema}".ducklake_metadata ` +
                           `SET value = '9999.0' WHERE key = 'version';`,
                     );

                     let err: unknown;
                     try {
                        await bootstrapCatalog("dl_mixed_again", cfg);
                     } catch (e) {
                        err = e;
                     }
                     expect(err).toBeInstanceOf(UnsupportedCatalogFormatError);
                     expect((err as Error).message).toContain("9999.0");
                  },
                  { timeout: 60000 },
               );

               // A fresh session, so what it has attached is only what the call
               // under test attached.
               const freshSession = async (label: string) => {
                  const workDir = await fs.mkdtemp(
                     path.join(os.tmpdir(), `dl-${label}-`),
                  );
                  const conn = new DuckDBConnection(label, ":memory:", workDir);
                  createdConnections.push(conn);
                  return conn;
               };

               const schemaExists = async (
                  conn: DuckDBConnection,
                  schema: string,
               ) => {
                  await conn.runSQL(
                     `ATTACH '${pgConnString()}' AS insp_s (TYPE postgres, READ_ONLY);`,
                  );
                  const r = await conn.runSQL(
                     `SELECT count(*) AS n FROM duckdb_schemas() ` +
                        `WHERE database_name = 'insp_s' AND schema_name = '${schema}';`,
                  );
                  return firstValue(r.rows) > 0;
               };

               it(
                  "finds a catalog that was never created absent, and attaches nothing",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     const schema = uniqueSchema("absent");
                     const cfg = await duckLakeConfig("dl_absent", schema);
                     const conn = await freshSession("dl_absent_probe");

                     expect(
                        await attachDuckLakeReadOnlyIfPresent(
                           conn,
                           "dl_absent",
                           cfg,
                        ),
                     ).toBe(false);
                     const attached = await conn.runSQL(
                        `SELECT count(*) AS n FROM duckdb_databases() WHERE database_name = 'dl_absent';`,
                     );
                     expect(firstValue(attached.rows)).toBe(0);
                     // Looking must not create the catalog, or its schema.
                     expect(await schemaExists(conn, schema)).toBe(false);
                  },
                  { timeout: 60000 },
               );

               it(
                  "attaches a catalog that exists",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     const schema = uniqueSchema("present");
                     const cfg = await duckLakeConfig("dl_present", schema);
                     const boot = await bootstrapCatalog("dl_present", cfg);
                     await boot.runSQL(
                        `CREATE OR REPLACE TABLE dl_present.t AS SELECT 3 AS x`,
                     );

                     const conn = await freshSession("dl_present_probe");
                     expect(
                        await attachDuckLakeReadOnlyIfPresent(
                           conn,
                           "dl_present",
                           cfg,
                        ),
                     ).toBe(true);
                     const r = await conn.runSQL(`SELECT x FROM dl_present.t;`);
                     expect(firstValue(r.rows)).toBe(3);
                  },
                  { timeout: 60000 },
               );

               it(
                  "lists a storage destination that was never built as a 404, not a failed attach",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     const schema = uniqueSchema("list_absent");
                     const cfg = await duckLakeConfig("dl_list", schema);
                     let err: unknown;
                     try {
                        await listStorageTables({
                           destinationName: "dl_list",
                           destinationConnection: {
                              name: "dl_list",
                              type: "ducklake",
                              ducklakeConnection: cfg,
                           } as ApiConnection,
                           schemaName: "main",
                           environmentPath: testEnvironmentPath,
                        });
                     } catch (e) {
                        err = e;
                     }
                     expect(err).toBeInstanceOf(StorageCatalogNotFoundError);
                     expect(internalErrorToHttpError(err as Error).status).toBe(
                        404,
                     );
                  },
                  { timeout: 60000 },
               );

               it(
                  "attaches without a metadataSchema exactly as before",
                  async () => {
                     if (!hasPostgresCredentials()) {
                        console.log("Skipping: PostgreSQL not configured");
                        return;
                     }
                     // Back-compat: the option is a conditional append, so an
                     // absent value emits the pre-existing ATTACH verbatim and
                     // DuckLake uses the catalog connection's default schema.
                     const cfg = await duckLakeConfig("dl_default");
                     const c = await bootstrapCatalog("dl_default", cfg);
                     await c.runSQL(
                        `CREATE OR REPLACE TABLE dl_default.t AS SELECT 7 AS x`,
                     );
                     const r = await c.runSQL(`SELECT x FROM dl_default.t;`);
                     expect(firstValue(r.rows)).toBe(7);

                     await c.runSQL(
                        `ATTACH '${pgConnString()}' AS insp2 (TYPE postgres, READ_ONLY);`,
                     );
                     const inPublic = await c.runSQL(
                        `SELECT count(*) AS n FROM insp2.public.ducklake_metadata;`,
                     );
                     expect(firstValue(inPublic.rows)).toBeGreaterThan(0);
                  },
                  { timeout: 60000 },
               );
            });
         });

         it("should throw error if DuckDB connection name conflicts with attached database", async () => {
            await expect(
               createTrackedConnections(
                  [
                     {
                        name: "conflict_db",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [
                              {
                                 name: "conflict_db",
                                 type: "postgres",
                                 postgresConnection: {
                                    connectionString:
                                       "postgresql://localhost/test",
                                 },
                              },
                           ],
                        },
                     },
                  ],
                  testEnvironmentPath,
               ),
            ).rejects.toThrow(/cannot conflict/);
         });

         it("should throw error if connection name is 'duckdb'", async () => {
            await expect(
               createTrackedConnections(
                  [
                     {
                        name: "duckdb",
                        type: "duckdb",
                        duckdbConnection: { attachedDatabases: [] },
                     },
                  ],
                  testEnvironmentPath,
               ),
            ).rejects.toThrow(/'duckdb' is reserved/);
         });

         it("should reject DuckDB connections with no attachments", async () => {
            // Env-level DuckDB connections must declare at least one
            // attached foreign database; the empty-array case is operator
            // confusion (the per-package "duckdb" sandbox already covers
            // the plain-in-memory use case).
            await expect(
               createTrackedConnections(
                  [
                     {
                        name: "empty_duckdb",
                        type: "duckdb",
                        duckdbConnection: { attachedDatabases: [] },
                     },
                  ],
                  testEnvironmentPath,
               ),
            ).rejects.toThrow(
               /must provide either attachedDatabases or non-empty setupSQL/,
            );
         });

         it("should reject unsupported DuckDB connector fields", async () => {
            await expect(
               createTrackedConnections(
                  [
                     {
                        name: "duckdb_with_unsupported_field",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [],
                           customUnsupportedField: "invalid",
                        },
                     } as unknown as ApiConnection,
                  ],
                  testEnvironmentPath,
               ),
            ).rejects.toThrow(/Unsupported DuckDB connection field/);
         });

         it("should reject environment-authored DuckDB policy fields", async () => {
            await expect(
               createTrackedConnections(
                  [
                     {
                        name: "duckdb_with_policy",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [],
                           securityPolicy: "sandboxed",
                        },
                     } as unknown as ApiConnection,
                  ],
                  testEnvironmentPath,
               ),
            ).rejects.toThrow(/Unsupported DuckDB connection field/);
         });

         it("should preserve Snowflake private-key auth options", async () => {
            const { malloyConnections, releaseConnections } =
               await createTrackedConnections(
                  [
                     {
                        name: "sf_private_key",
                        type: "snowflake",
                        snowflakeConnection: {
                           account: "test-account",
                           username: "test-user",
                           privateKey:
                              "-----BEGIN PRIVATE KEY-----MIIB-----END PRIVATE KEY-----",
                           warehouse: "test-warehouse",
                        },
                     },
                  ],
                  testEnvironmentPath,
               );

            try {
               const connection = malloyConnections.get(
                  "sf_private_key",
               ) as unknown as { connOptions: Record<string, unknown> };
               expect(connection.connOptions.authenticator).toBe(
                  "SNOWFLAKE_JWT",
               );
               expect(connection.connOptions.privateKey).toContain(
                  "BEGIN PRIVATE KEY",
               );
            } finally {
               await releaseConnections();
            }
         });

         it("should drop explicitly-null Snowflake options from private-key connOptions", async () => {
            // This is the path that actually throws. A Snowflake connection
            // bypasses the core connection registry (which strips nulls itself)
            // and is built directly by buildSnowflakeConnection, where
            // cloneApiConnection's shallow spread leaves nulls intact. A
            // surviving null reaches SnowflakeConnection.getDigest(), whose
            // makeDigest reads `.length` off each part and special-cases only
            // `undefined` -- so the digest throws, and because it is taken by the
            // package-load worker's metadata RPC, the symptom is a whole package
            // failing to load rather than a connection error.
            //
            // The fixture above omits these fields, making them `undefined`,
            // which never reproduced the bug. They must be explicitly null here.
            const { malloyConnections, releaseConnections } =
               await createTrackedConnections(
                  [
                     {
                        name: "sf_private_key_nulls",
                        type: "snowflake",
                        snowflakeConnection: {
                           account: "test-account",
                           username: "test-user",
                           privateKey:
                              "-----BEGIN PRIVATE KEY-----MIIB-----END PRIVATE KEY-----",
                           warehouse: "test-warehouse",
                           database: null,
                           schema: null,
                           role: null,
                           password: null,
                           privateKeyPass: null,
                        },
                     },
                  ],
                  testEnvironmentPath,
               );

            try {
               const connection = malloyConnections.get(
                  "sf_private_key_nulls",
               ) as unknown as {
                  connOptions: Record<string, unknown>;
                  getDigest: () => string;
               };
               // Absent, not null: `null` is what breaks the digest.
               for (const field of [
                  "database",
                  "schema",
                  "role",
                  "password",
                  "privateKeyPass",
               ]) {
                  expect(connection.connOptions[field]).toBeUndefined();
               }
               // The real oracle: the digest is what threw, so compute it.
               expect(() => connection.getDigest()).not.toThrow();
               expect(typeof connection.getDigest()).toBe("string");
            } finally {
               await releaseConnections();
            }
         });

         it("should translate Trino Peaka credentials to core extraCredential", () => {
            const assembled = assembleEnvironmentConnections(
               [
                  {
                     name: "trino_peaka",
                     type: "trino",
                     trinoConnection: {
                        server: "https://example.com",
                        port: 443,
                        catalog: "catalog",
                        schema: "schema",
                        user: "user",
                        peakaKey: "peaka-secret",
                     },
                  },
               ],
               testEnvironmentPath,
            );

            expect(
               assembled.pojo.connections.trino_peaka.extraCredential,
            ).toEqual({ peakaKey: "peaka-secret" });
            expect(
               assembled.pojo.connections.trino_peaka.extraConfig,
            ).toBeUndefined();
         });

         it("should validate environment-level BigQuery service account keys", () => {
            expect(() =>
               assembleEnvironmentConnections(
                  [
                     {
                        name: "bq_invalid",
                        type: "bigquery",
                        bigqueryConnection: {
                           defaultProjectId: "test-environment",
                           serviceAccountKeyJson: '{"invalid":"key"}',
                        },
                     },
                  ],
                  testEnvironmentPath,
               ),
            ).toThrow(/missing "type" field/);
         });

         it("should preserve PGSSLMODE for environment-level Postgres", () => {
            const previousPgSslMode = process.env.PGSSLMODE;
            process.env.PGSSLMODE = "require";
            try {
               const assembled = assembleEnvironmentConnections(
                  [
                     {
                        name: "pg_ssl",
                        type: "postgres",
                        postgresConnection: {
                           host: "localhost",
                           port: 5432,
                           userName: "user",
                           password: "pass",
                           databaseName: "db",
                        },
                     },
                  ],
                  testEnvironmentPath,
               );

               expect(
                  assembled.pojo.connections.pg_ssl.connectionString,
               ).toContain("sslmode=require");
            } finally {
               if (previousPgSslMode === undefined) {
                  delete process.env.PGSSLMODE;
               } else {
                  process.env.PGSSLMODE = previousPgSslMode;
               }
            }
         });

         const testPostgresFields = () => ({
            host: process.env.POSTGRES_TEST_HOST,
            port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
            userName: process.env.POSTGRES_TEST_USER!,
            password: process.env.POSTGRES_TEST_PASSWORD!,
            databaseName: process.env.POSTGRES_TEST_DATABASE,
         });

         const buildPlainPostgresConfig = () =>
            buildEnvironmentMalloyConfig(
               [
                  {
                     name: "pg_pooled",
                     type: "postgres",
                     postgresConnection: testPostgresFields(),
                  },
               ],
               testEnvironmentPath,
            );

         it(
            "should resolve a plain environment-level Postgres connection as pooled and capped",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               // The pool's resolved options, not just the constructor arguments.
               const config = buildPlainPostgresConfig();

               try {
                  const connection =
                     await config.malloyConfig.connections.lookupConnection(
                        "pg_pooled",
                     );
                  expect(connection.isPool()).toBe(true);
                  // isPool() narrows to a type without getPool().
                  const pooled =
                     connection as unknown as PooledPostgresConnection;
                  // Its pool is the session broker's, over the database's cap.
                  await pooled.getPool();

                  // runSQL de-JSONs each row via row.row.
                  const result = await connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT 1 AS ok) t",
                  );
                  expect(result.rows[0]).toEqual({ ok: 1 });
               } finally {
                  await config.releaseConnections();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should size a plain Postgres connection's pools from PUBLISHER_SESSIONS_QUERY_POOL_SIZE and PUBLISHER_SESSIONS_BUILD_POOL_SIZE",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }
               const { restore } = installSettings({
                  env: {
                     PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "3",
                     PUBLISHER_SESSIONS_BUILD_POOL_SIZE: "1",
                  },
               });
               const config = buildPlainPostgresConfig();
               try {
                  const connection =
                     await config.malloyConfig.connections.lookupConnection(
                        "pg_pooled",
                     );
                  await connection.runSQL("SELECT 1");
                  const status = sessionBroker()
                     .connectionStatus()
                     .find((c) => c.connection === "pg_pooled");
                  expect(status?.sessions).toMatchObject({
                     query: { size: 3 },
                     build: { size: 1 },
                     catalog: { query: { size: 3 } },
                  });
               } finally {
                  await config.releaseConnections();
                  restore();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should keep a plain Postgres connection usable after more row-cap overflows than its pool size",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               // Each overflow stops its stream early; one more than the pool size
               // shows that every early stop returns its slot.
               const config = buildPlainPostgresConfig();
               try {
                  const connection =
                     await config.malloyConfig.connections.lookupConnection(
                        "pg_pooled",
                     );
                  if (!isStreamingConnection(connection)) {
                     throw new Error(
                        "Expected a streaming Postgres connection",
                     );
                  }
                  const manyRows =
                     "SELECT row_to_json(t) AS row FROM (SELECT generate_series(1, 1000) AS n) t";
                  for (let i = 0; i < 6; i++) {
                     await expect(
                        streamSqlWithBudget(
                           connection,
                           manyRows,
                           { rowLimit: 11 },
                           { maxRows: 10, maxBytes: 0 },
                        ),
                     ).rejects.toBeInstanceOf(PayloadTooLargeError);
                  }
                  // Every early stop gave its session back: none is lent.
                  expect(
                     sessionTotals().find((d) =>
                        d.connections.some((c) => c.connection === "pg_pooled"),
                     )?.inUse ?? 0,
                  ).toBe(0);
                  const result = await connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT 42 AS answer) t",
                  );
                  expect(result.rows).toEqual([{ answer: 42 }]);
               } finally {
                  await config.releaseConnections();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should not carry one query's session state into the next query on a plain Postgres connection",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               // now() equals statement_timestamp() only outside a transaction left
               // open by an earlier query.
               const config = buildPlainPostgresConfig();
               const probe =
                  "SELECT row_to_json(t) AS row FROM (SELECT current_setting('search_path') AS search_path, now() = statement_timestamp() AS own_txn) t";
               try {
                  const connection =
                     await config.malloyConfig.connections.lookupConnection(
                        "pg_pooled",
                     );
                  const before = (await connection.runSQL(probe)).rows[0];
                  await connection.runSQL("SET search_path TO no_such_schema");
                  await connection.runSQL("BEGIN");
                  const after = (await connection.runSQL(probe)).rows[0];
                  expect(after).toEqual(before);
                  expect(after).toEqual(
                     expect.objectContaining({ own_txn: true }),
                  );
               } finally {
                  await config.releaseConnections();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should fail a query that waited out a full pool with ConnectionPoolExhaustedError on a plain Postgres connection",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const { restore } = installSettings({
                  env: {
                     PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "1",
                     PUBLISHER_SESSIONS_WAIT_MS: "200",
                  },
               });
               const connection = new EnvironmentPooledPostgresConnection({
                  name: "pg_wait",
                  host: process.env.POSTGRES_TEST_HOST,
                  port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                  username: process.env.POSTGRES_TEST_USER,
                  password: process.env.POSTGRES_TEST_PASSWORD,
                  databaseName: process.env.POSTGRES_TEST_DATABASE,
               });
               const expectExhausted = async (run: Promise<unknown>) => {
                  const thrown = await run.catch((e: unknown) => e);
                  expect(thrown).toBeInstanceOf(ConnectionPoolExhaustedError);
                  expect((thrown as Error).message).toContain(
                     "Connection 'pg_wait' has no free database session for its query pool: this server holds at most 1 in that pool of the connection",
                  );
                  expect(
                     (thrown as ConnectionPoolExhaustedError).pool,
                  ).toMatchObject({
                     connection: "pg_wait",
                     class: "query",
                     cap: 1,
                     inUse: 1,
                     cause: "cap",
                  });
               };
               const one =
                  "SELECT row_to_json(t) AS row FROM (SELECT 1 AS v) t";
               try {
                  await connection.getPool();
                  const holding = connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT pg_sleep(2)::text AS s) t",
                  );
                  await new Promise((resolve) => setTimeout(resolve, 100));
                  await expectExhausted(connection.runSQL(one));
                  const drain = async () => {
                     for await (const _row of connection.runSQLStream(one)) {
                        // drain
                     }
                  };
                  await expectExhausted(drain());
                  await holding;
               } finally {
                  await connection.close();
                  restore();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should read a .sql() source's schema on the catalog connection, while the query pool is full (e)",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }

               const { restore } = installSettings({
                  env: {
                     PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "1",
                     PUBLISHER_SESSIONS_WAIT_MS: "200",
                  },
               });
               class OneSessionShortWait extends EnvironmentPooledPostgresConnection {
                  schemaReadClient() {
                     return this.getClient();
                  }
               }
               const connection = new OneSessionShortWait({
                  name: "pg_sql_schema",
                  host: process.env.POSTGRES_TEST_HOST,
                  port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                  username: process.env.POSTGRES_TEST_USER,
                  password: process.env.POSTGRES_TEST_PASSWORD,
                  databaseName: process.env.POSTGRES_TEST_DATABASE,
               });
               const sqlRef = (selectStr: string) =>
                  ({
                     connection: "pg_sql_schema",
                     selectStr,
                  }) as Parameters<
                     EnvironmentPooledPostgresConnection["fetchSchemaForSQLStruct"]
                  >[0];
               try {
                  const inUse = () =>
                     sessionTotals().find((d) =>
                        d.connections.some(
                           (c) => c.connection === "pg_sql_schema",
                        ),
                     )?.inUse ?? 0;
                  // A free pool: the read takes one of its sessions and gives
                  // it back after.
                  const read = await connection.fetchSchemaForSQLStruct(
                     sqlRef("SELECT 1 AS a, 'x'::text AS b"),
                     {},
                  );
                  expect(read.error).toBeUndefined();
                  expect(
                     (
                        read.structDef as { fields: { name: string }[] }
                     ).fields.map((f) => f.name),
                  ).toEqual(["a", "b"]);
                  expect(inUse()).toBe(0);
                  // Any other member of the read's client is the pooled
                  // session's own, not a stub.
                  const client = await connection.schemaReadClient();
                  await client.connect();
                  expect(
                     typeof (client as unknown as { processID?: unknown })
                        .processID,
                  ).toBe("number");
                  expect(client.listenerCount("error")).toBeGreaterThan(0);
                  expect((await client.query("SELECT 1 AS one")).rows).toEqual([
                     { one: 1 },
                  ]);
                  await client.end();
                  expect(inUse()).toBe(0);
                  // The query pool's one session taken: the read runs on the
                  // catalog connection, never waiting behind the query.
                  const holding = connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT pg_sleep(2)::text AS s) t",
                  );
                  await new Promise((resolve) => setTimeout(resolve, 100));
                  const started = performance.now();
                  const during = await connection.fetchSchemaForSQLStruct(
                     sqlRef("SELECT 2 AS c"),
                     {},
                  );
                  expect(during.error).toBeUndefined();
                  expect(performance.now() - started).toBeLessThan(1_500);
                  await holding;
               } finally {
                  await connection.close();
                  restore();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should apply a direct connection's statementTimeoutMilliseconds on the database",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }
               const config = buildEnvironmentMalloyConfig(
                  [
                     {
                        name: "pg_stmt_timeout",
                        type: "postgres",
                        postgresConnection: {
                           ...testPostgresFields(),
                           statementTimeoutMilliseconds: 750,
                        },
                     },
                  ],
                  testEnvironmentPath,
               );
               try {
                  const connection =
                     await config.malloyConfig.connections.lookupConnection(
                        "pg_stmt_timeout",
                     );
                  // The server's own view of the session setting, not ours.
                  const setting = await connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT current_setting('statement_timeout') AS v) t",
                  );
                  expect(setting.rows[0]).toEqual({ v: "750ms" });
                  // And the server enforces it: a statement that outlives the
                  // timeout is cancelled rather than left to run.
                  await expect(
                     connection.runSQL(
                        "SELECT row_to_json(t) AS row FROM (SELECT pg_sleep(2)::text AS s) t",
                     ),
                  ).rejects.toThrow(
                     "canceling statement due to statement timeout",
                  );
               } finally {
                  await config.releaseConnections();
               }
            },
            { timeout: 30000 },
         );

         it(
            "should connect a direct connection with the sslmode it sets, not the deployment's",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }
               // The test server runs without TLS, which makes the mode that
               // reached pg observable: `disable` connects, `no-verify`
               // demands TLS and is refused.
               const lookupAndQuery = async (
                  sslmode: "disable" | "no-verify",
               ) => {
                  const config = buildEnvironmentMalloyConfig(
                     [
                        {
                           name: `pg_ssl_${sslmode.replace("-", "_")}`,
                           type: "postgres",
                           postgresConnection: {
                              ...testPostgresFields(),
                              sslmode,
                           },
                        },
                     ],
                     testEnvironmentPath,
                  );
                  try {
                     const connection =
                        await config.malloyConfig.connections.lookupConnection(
                           `pg_ssl_${sslmode.replace("-", "_")}`,
                        );
                     return await connection.runSQL(
                        "SELECT row_to_json(t) AS row FROM (SELECT 1 AS ok) t",
                     );
                  } finally {
                     await config.releaseConnections();
                  }
               };
               const previous = process.env.PGSSLMODE;
               // The deployment default says the opposite of each field, so
               // a pass proves the field won.
               process.env.PGSSLMODE = "no-verify";
               try {
                  const result = await lookupAndQuery("disable");
                  expect(result.rows[0]).toEqual({ ok: 1 });
               } finally {
                  process.env.PGSSLMODE = "disable";
               }
               try {
                  await expect(lookupAndQuery("no-verify")).rejects.toThrow(
                     "The server does not support SSL connections",
                  );
               } finally {
                  if (previous === undefined) delete process.env.PGSSLMODE;
                  else process.env.PGSSLMODE = previous;
               }
            },
            { timeout: 30000 },
         );

         it(
            "should apply an attached database's statementTimeoutMilliseconds through DuckDB",
            async () => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }
               const { malloyConnections } = await createTrackedConnections(
                  [
                     {
                        name: "duckdb_pg_stmt_timeout",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [
                              {
                                 name: "pg_stmt_timeout",
                                 type: "postgres",
                                 postgresConnection: {
                                    ...testPostgresFields(),
                                    statementTimeoutMilliseconds: 750,
                                 },
                              },
                           ],
                        },
                     },
                  ],
                  testEnvironmentPath,
               );
               const connection = malloyConnections.get(
                  "duckdb_pg_stmt_timeout",
               ) as DuckDBConnection;
               createdConnections.push(connection);
               // postgres_query runs on the attach's own Postgres session, so
               // this reads the setting the libpq `options` pair gave it.
               const result = await runInternalSQL(
                  connection,
                  "SELECT * FROM postgres_query('pg_stmt_timeout', 'SELECT current_setting(''statement_timeout'') AS v')",
               );
               expect(Object.values(result.rows[0])[0]).toBe("750ms");
            },
            { timeout: 30000 },
         );

         it.each(["uri", "keyword"] as const)(
            "should keep a %s connectionString's own options when adding the statement timeout to an attach",
            async (form) => {
               if (!hasPostgresCredentials()) {
                  console.log(
                     "Skipping: PostgreSQL credentials not configured",
                  );
                  return;
               }
               const f = testPostgresFields();
               const connectionString =
                  form === "uri"
                     ? `postgresql://${encodeURIComponent(f.userName)}:${encodeURIComponent(f.password)}@${f.host}:${f.port}/${f.databaseName}?options=${encodeURIComponent("-c search_path=pg_catalog -c statement_timeout=100")}`
                     : `host=${f.host} port=${f.port} dbname=${f.databaseName} user=${f.userName} password=${f.password} options='-c search_path=pg_catalog -c statement_timeout=100'`;
               const name = `pg_opts_${form}`;
               const { malloyConnections } = await createTrackedConnections(
                  [
                     {
                        name: `duckdb_${name}`,
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [
                              {
                                 name,
                                 type: "postgres",
                                 postgresConnection: {
                                    connectionString,
                                    statementTimeoutMilliseconds: 750,
                                 },
                              },
                           ],
                        },
                     },
                  ],
                  testEnvironmentPath,
               );
               const connection = malloyConnections.get(
                  `duckdb_${name}`,
               ) as DuckDBConnection;
               createdConnections.push(connection);
               // libpq's own parse of the merged string, read back from the
               // session it opened: the string's search_path survives and the
               // field's timeout replaces the string's.
               const result = await runInternalSQL(
                  connection,
                  `SELECT * FROM postgres_query('${name}', 'SELECT current_setting(''search_path'') AS sp, current_setting(''statement_timeout'') AS st')`,
               );
               expect(result.rows[0]).toEqual({
                  sp: "pg_catalog",
                  st: "750ms",
               });
            },
            { timeout: 30000 },
         );

         it("should use environment-root-relative file paths for environment-level DuckDB", async () => {
            const insideCsvPath = path.join(testEnvironmentPath, "inside.csv");
            await fs.writeFile(insideCsvPath, "id\n1\n");

            const minimalGcsAttachment = {
               name: "test_gcs",
               type: "gcs" as const,
               gcsConnection: {
                  keyId: "test-key-id",
                  secret: "test-secret",
               },
            };

            const { malloyConnections } = await createTrackedConnections(
               [
                  {
                     name: "environment_scoped_duckdb",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [minimalGcsAttachment],
                     },
                  },
               ],
               testEnvironmentPath,
            );

            const connection = malloyConnections.get(
               "environment_scoped_duckdb",
            ) as DuckDBConnection;
            createdConnections.push(connection);

            const assembled = assembleEnvironmentConnections(
               [
                  {
                     name: "environment_scoped_duckdb",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [minimalGcsAttachment],
                     },
                  },
               ],
               testEnvironmentPath,
            );
            expect(
               assembled.pojo.connections.environment_scoped_duckdb
                  .workingDirectory,
            ).toBeUndefined();
            expect(
               assembled.pojo.connections.environment_scoped_duckdb
                  .securityPolicy,
            ).toBeUndefined();

            await expect(
               connection.runSQL("SELECT * FROM read_csv_auto('inside.csv')"),
            ).resolves.toBeDefined();
         });

         it("should keep external access available for federated DuckDB entries", () => {
            const assembled = assembleEnvironmentConnections(
               [
                  {
                     name: "federated_duckdb",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [
                           {
                              name: "pg",
                              type: "postgres",
                              postgresConnection: {
                                 host: "localhost",
                                 port: 5432,
                                 userName: "user",
                                 password: "pass",
                                 databaseName: "db",
                              },
                           },
                        ],
                     },
                  },
               ],
               testEnvironmentPath,
            );

            const entry = assembled.pojo.connections.federated_duckdb;
            expect(entry.securityPolicy).toBeUndefined();
            expect(entry.enableExternalAccess).toBeUndefined();
            expect(entry.allowedDirectories).toBeUndefined();
         });

         it("should keep external access available for MotherDuck entries", () => {
            const assembled = assembleEnvironmentConnections(
               [
                  {
                     name: "md",
                     type: "motherduck",
                     motherduckConnection: {
                        accessToken: "token",
                        database: "db",
                     },
                  },
               ],
               testEnvironmentPath,
            );

            const entry = assembled.pojo.connections.md;
            expect(entry.securityPolicy).toBeUndefined();
            expect(entry.enableExternalAccess).toBeUndefined();
            expect(entry.allowedDirectories).toBeUndefined();
         });

         it("should handle already attached database gracefully", async () => {
            if (!hasPostgresCredentials()) {
               console.log("Skipping: PostgreSQL credentials not configured");
               return;
            }

            const postgresAttachment: AttachedDatabase = {
               name: "pg_duplicate",
               type: "postgres",
               postgresConnection: {
                  host: process.env.POSTGRES_TEST_HOST,
                  port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                  userName: process.env.POSTGRES_TEST_USER!,
                  password: process.env.POSTGRES_TEST_PASSWORD!,
                  databaseName: process.env.POSTGRES_TEST_DATABASE,
               },
            };

            const { malloyConnections } = await createTrackedConnections(
               [
                  {
                     name: "duckdb_duplicate_test",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [
                           postgresAttachment,
                           postgresAttachment,
                        ],
                     },
                  },
               ],
               testEnvironmentPath,
            );

            const connection = malloyConnections.get(
               "duckdb_duplicate_test",
            ) as DuckDBConnection;
            createdConnections.push(connection);
            expect(connection).toBeDefined();
         });
      });
   });

   describe("testConnectionConfig", () => {
      // Where the specs below send a Postgres connection that has to fail.
      let unreachable: ClosingListener;
      beforeAll(async () => {
         unreachable = await startClosingListener();
      });
      afterAll(async () => {
         await unreachable.close();
      });

      it(
         "should successfully test valid PostgreSQL connection",
         async () => {
            if (!hasPostgresCredentials()) {
               console.log("Skipping: PostgreSQL credentials not configured");
               return;
            }

            const result = await testConnectionConfig({
               name: "test_postgres",
               type: "postgres",
               postgresConnection: {
                  host: process.env.POSTGRES_TEST_HOST,
                  port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                  userName: process.env.POSTGRES_TEST_USER!,
                  password: process.env.POSTGRES_TEST_PASSWORD!,
                  databaseName: process.env.POSTGRES_TEST_DATABASE,
               },
            });

            expect(result.status).toBe("ok");
            expect(result.errorMessage).toBe("");
         },
         { timeout: 30000 },
      );

      it(
         "should fail for invalid PostgreSQL credentials",
         async () => {
            const result = await testConnectionConfig({
               name: "test_postgres_invalid",
               type: "postgres",
               postgresConnection: {
                  host: process.env.POSTGRES_TEST_HOST,
                  port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
                  userName: "invalid_user",
                  password: "invalid_password",
                  databaseName: "nonexistent",
               },
            });

            expect(result.status).toBe("failed");
            expect(result.errorMessage).toBeDefined();
         },
         { timeout: 30000 },
      );

      it("should fail for missing connection name", async () => {
         const result = await testConnectionConfig({
            name: "",
            type: "postgres",
            postgresConnection: {},
         });

         expect(result.status).toBe("failed");
         expect(result.errorMessage).toContain("name is required");
      });

      // The connection test is unauthenticated and stores nothing, so it is
      // where an unscreened setupSQL would run first. The marker file is the
      // proof: setupSQL either ran (file present) or it did not.
      describe("DuckDB setupSQL opt-in", () => {
         let restoreSettings: (() => void) | undefined;
         let dir: string;

         beforeEach(async () => {
            dir = await fs.mkdtemp(path.join(os.tmpdir(), "setupsql-gate-"));
         });

         afterEach(async () => {
            restoreSettings?.();
            restoreSettings = undefined;
            await fs.rm(dir, { recursive: true, force: true });
         });

         const markerConfig = (marker: string): ApiConnection => ({
            name: "setup_sql_gate",
            type: "duckdb",
            duckdbConnection: {
               setupSQL: `COPY (SELECT 1 AS ran) TO '${marker}'`,
            },
         });

         const exists = (file: string) =>
            fs.access(file).then(
               () => true,
               () => false,
            );

         it("refuses setupSQL without running it when the opt-in is unset", async () => {
            restoreSettings = installSettings({ env: {} }).restore;
            const marker = path.join(dir, "ran.csv");

            const result = await testConnectionConfig(markerConfig(marker));

            expect(result.status).toBe("failed");
            expect(result.errorMessage).toContain(
               "PUBLISHER_ALLOW_DUCKDB_SETUP_SQL=true",
            );
            expect(await exists(marker)).toBe(false);
         });

         it("runs setupSQL when the opt-in is set", async () => {
            restoreSettings = installSettings({
               env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
            }).restore;

            // An error only a statement that ran can raise.
            const result = await testConnectionConfig({
               name: "setup_sql_gate",
               type: "duckdb",
               duckdbConnection: {
                  setupSQL: "SELECT error('setupSQL ran')",
               },
            });

            expect(result.status).toBe("failed");
            expect(result.errorMessage).toContain("setupSQL ran");
         });

         it("runs setupSQL confined to the environment directory", async () => {
            restoreSettings = installSettings({
               env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
            }).restore;
            const marker = path.join(dir, "ran.csv");

            const result = await testConnectionConfig(markerConfig(marker));

            // A write outside it is refused (duckdb_lockdown.ts).
            expect(result.status).toBe("failed");
            expect(await exists(marker)).toBe(false);
         });
      });

      // These specs drive real attach failures offline: the closing listener
      // accepts the connection and drops it, so DuckDB's postgres extension
      // fails with "server closed the connection unexpectedly" and echoes the
      // attach path into the error message. The assertions prove that the
      // message reaches the caller with no credential in it: the attach path
      // carries none, and the redaction still covers anything that would.
      describe("errorMessage redaction", () => {
         const leakedPassword = "supersecretpw";

         // The security invariant is unconditional: the cleartext password
         // must never appear (this is also what fails if the fix regresses).
         // Once the attach path has reached the message (the attach got as
         // far as the connect refusal, so the host is present), it carries
         // neither a password keyword nor URI userinfo, redacted or not. On a
         // runner where a DuckDB extension can't load, the attach fails
         // earlier with a message that carries no attach path at all.
         const expectRedacted = (errorMessage: string | undefined) => {
            expect(errorMessage).not.toContain(leakedPassword);
            if (
               typeof errorMessage === "string" &&
               errorMessage.includes("127.0.0.1")
            ) {
               expect(errorMessage).not.toContain("password=");
               expect(errorMessage).not.toContain("alice");
            }
         };

         it(
            "redacts a URL-form DSN in a failed duckdb attached-postgres test",
            async () => {
               const result = await testConnectionConfig({
                  name: "redact_pg_url",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "redact_pg_url_db",
                           type: "postgres",
                           postgresConnection: {
                              connectionString: `postgres://alice:${leakedPassword}@127.0.0.1:${unreachable.port}/mydb`,
                           },
                        },
                     ],
                  },
               });

               expect(result.status).toBe("failed");
               expectRedacted(result.errorMessage);
            },
            { timeout: 30000 },
         );

         it(
            "redacts a keyword-form connection string in a failed duckdb attached-postgres test",
            async () => {
               const result = await testConnectionConfig({
                  name: "redact_pg_kw",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "redact_pg_kw_db",
                           type: "postgres",
                           postgresConnection: {
                              host: "127.0.0.1",
                              port: unreachable.port,
                              userName: "alice",
                              password: leakedPassword,
                              databaseName: "mydb",
                           },
                        },
                     ],
                  },
               });

               expect(result.status).toBe("failed");
               expectRedacted(result.errorMessage);
            },
            { timeout: 30000 },
         );

         it(
            "redacts the catalog DSN in a failed ducklake connection test",
            async () => {
               const result = await testConnectionConfig({
                  name: "redact_ducklake",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: {
                           connectionString: `postgres://alice:${leakedPassword}@127.0.0.1:${unreachable.port}/mydb`,
                        },
                     },
                     storage: {
                        bucketUrl: "s3://redact-test-bucket",
                        s3Connection: {
                           accessKeyId: "testkey",
                           secretAccessKey: "testsecret",
                        },
                     },
                  },
               });

               expect(result.status).toBe("failed");
               expectRedacted(result.errorMessage);
            },
            { timeout: 30000 },
         );

         // The three specs above depend on the DuckDB postgres extension
         // loading so the attach reaches a DSN-bearing connection failure.
         // This one pins the redaction wiring independently: stub runSQL to
         // throw a DSN-bearing error, so the failure carries a secret whether
         // or not any extension is available, and assert it comes back
         // redacted. (`expectRedacted` would pass vacuously here because a
         // no-DSN failure trivially satisfies the not-contains invariant.)
         it("redacts a DSN thrown before any extension loads (stubbed runSQL)", async () => {
            const dsn = `postgres://alice:${leakedPassword}@127.0.0.1:5432/db`;
            sinon
               .stub(DuckDBConnection.prototype, "runSQL")
               .rejects(
                  new Error(
                     `IO Error: Unable to connect to Postgres at "${dsn}"`,
                  ),
               );

            const result = await testConnectionConfig({
               name: "redact_stubbed",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        name: "probe_db",
                        type: "postgres",
                        postgresConnection: {
                           host: "127.0.0.1",
                           port: 1,
                           userName: "u",
                           password: "p",
                           databaseName: "d",
                        },
                     },
                  ],
               },
            });

            expect(result.status).toBe("failed");
            expect(result.errorMessage).not.toContain(leakedPassword);
            expect(result.errorMessage).toContain(":***@");
         });

         // Best-effort, not the primary pin: `installAndLoadExtension` runs
         // before the ATTACH, so on a runner that cannot load the ducklake
         // extension this never reaches the parse error and passes without
         // proving anything. The deterministic pins are the stubbed
         // `AS "evil-db"` spec below and the ducklake alias assertions in
         // connection_federation.spec.ts.
         //
         // `SAFE_NAME_RE` admits `-`, so a hyphenated name clears both guards
         // and then, unquoted, fails to PARSE at the hyphen -- putting the error
         // position after the DSN literal. DuckDB renders a bounded window
         // around that position, and at some DSN lengths the window opens
         // between the scheme and the password: `//alice:supersecretpw@...`.
         // Every `redactPgSecrets` pass anchors on `scheme://user:`, so a window
         // that clips the scheme redacts nothing and the password comes back
         // whole. Which lengths land in that band depends on the window width,
         // so sweep a spread rather than one value -- a single length would go
         // vacuously green if DuckDB ever widened it.
         it(
            "redacts the catalog DSN under a hyphenated ducklake name",
            async () => {
               const leaks: number[] = [];
               for (let length = 8; length <= 56; length += 6) {
                  const database = "d".repeat(length);
                  const result = await testConnectionConfig({
                     name: "prod-lake",
                     type: "ducklake",
                     ducklakeConnection: {
                        catalog: {
                           postgresConnection: {
                              connectionString: `postgres://alice:${leakedPassword}@127.0.0.1:${unreachable.port}/${database}`,
                           },
                        },
                        storage: {
                           bucketUrl: "s3://redact-test-bucket",
                           s3Connection: {
                              accessKeyId: "testkey",
                              secretAccessKey: "testsecret",
                           },
                        },
                     },
                  });

                  expect(result.status).toBe("failed");
                  if ((result.errorMessage ?? "").includes(leakedPassword)) {
                     leaks.push(length);
                  }
               }
               expect(leaks).toEqual([]);
            },
            { timeout: 60000 },
         );

         // The DSN-leak fix itself, pinned without depending on any extension:
         // an attached-database alias unquoted after the DSN literal fails to
         // parse, which is what truncates the redactor's anchor away. A name
         // off `attachedDatabases[].name`'s pattern (a hyphen) is now refused
         // before any ATTACH, and a valid one is still quoted.
         it("refuses a hyphenated attached-database alias, and quotes a valid one, in the ATTACH", async () => {
            const sql: string[] = [];
            sinon
               .stub(DuckDBConnection.prototype, "runSQL")
               .callsFake(async (query: string) => {
                  sql.push(query);
                  return { rows: [], totalRows: 0, runStats: {} } as never;
               });

            const withAlias = (name: string) =>
               testConnectionConfig({
                  name: "probe_duckdb",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name,
                           type: "postgres",
                           postgresConnection: {
                              connectionString: `postgres://alice:${leakedPassword}@127.0.0.1:1/db`,
                           },
                        },
                     ],
                  },
               });
            const isPostgresAttach = (q: string) =>
               q.startsWith("ATTACH") && q.includes("TYPE postgres");

            const refused = await withAlias("evil-db");
            expect(refused.status).toBe("failed");
            expect(refused.errorMessage).toContain("attachedDatabases[0].name");
            expect(refused.errorMessage).not.toContain(leakedPassword);
            expect(sql.some(isPostgresAttach)).toBe(false);

            await withAlias("Evil_db");
            const attach = sql.find(isPostgresAttach);
            expect(attach).toBeDefined();
            expect(attach).toContain('AS "Evil_db"');
            expect(attach).not.toContain(leakedPassword);
         });

         // A config that predates the API's refusal still loads; the attach
         // loop skips a database type's entry under a reserved catalog name
         // rather than ATTACH it, and keeps attaching the others.
         it("never ATTACHes an attached database under a catalog name DuckDB reserves", async () => {
            const sql: string[] = [];
            sinon
               .stub(DuckDBConnection.prototype, "runSQL")
               .callsFake(async (query: string) => {
                  sql.push(query);
                  return { rows: [], totalRows: 0, runStats: {} } as never;
               });
            const postgres = (name: string) => ({
               name,
               type: "postgres" as const,
               postgresConnection: {
                  connectionString: "postgres://u@127.0.0.1:1/db",
               },
            });

            await testConnectionConfig({
               name: "probe_duckdb",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     postgres("System"),
                     postgres("temp"),
                     postgres("warehouse"),
                  ],
               },
            });
            const attaches = sql.filter((q) => q.startsWith("ATTACH"));
            expect(attaches.some((q) => /AS "(System|temp)"/.test(q))).toBe(
               false,
            );
            expect(attaches.some((q) => q.includes('AS "warehouse"'))).toBe(
               true,
            );
         });

         it("hands libpq require, not no-verify, in an attached database's raw connectionString", async () => {
            const sql: string[] = [];
            sinon
               .stub(DuckDBConnection.prototype, "runSQL")
               .callsFake(async (query: string) => {
                  sql.push(query);
                  return { rows: [], totalRows: 0, runStats: {} } as never;
               });

            await testConnectionConfig({
               name: "probe_noverify",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        name: "pg_nv",
                        type: "postgres",
                        postgresConnection: {
                           connectionString:
                              "postgres://u:p@127.0.0.1:1/db?sslmode=no-verify",
                        },
                     },
                  ],
               },
            });

            const attach = sql.find(
               (q) => q.startsWith("ATTACH") && q.includes("TYPE postgres"),
            );
            expect(attach).toContain("sslmode=require");
            expect(attach).not.toContain("no-verify");
         });

         // An absent alias must fail before the ATTACH is built: emitting
         // `AS ""` runs a statement carrying the DSN and fails at the alias,
         // which is the truncation that defeats redaction.
         it("fails a nameless attached database without running the DSN", async () => {
            const result = await testConnectionConfig({
               name: "probe_noname",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        type: "postgres",
                        postgresConnection: {
                           connectionString: `postgres://alice:${leakedPassword}@127.0.0.1:1/analytics_db`,
                        },
                     },
                  ],
               },
            } as never);

            expect(result.status).toBe("failed");
            expect(result.errorMessage).not.toContain(leakedPassword);
            // The load-bearing half: it must fail at the guard, not at DuckDB
            // parsing `AS ""`. A short DSN still redacts cleanly, so the
            // not-contains check alone would pass either way.
            expect(result.errorMessage).toContain(
               "Attached database name is required",
            );
         });
      });

      // testConnectionConfig isolates the throwaway config in a fresh temp
      // directory, so a connection test never reads, writes, or deletes a file
      // in the server's cwd, and a path-traversal name is rejected outright.
      describe("connection-name path safety", () => {
         it("rejects a path-traversal connection name without touching the filesystem", async () => {
            // Unique per run: the finally deletes this path unconditionally,
            // so a fixed name could remove an unrelated file that happened to
            // sit there.
            const probe = `redact_traversal_probe_${process.pid}_${Date.now()}`;
            const traversalName = `../${probe}`;
            // Where a regressed guard would actually land: the throwaway config
            // is rooted at an mkdtemp directory, so a `../name` escape resolves
            // one level up into tmpdir, never into cwd.
            const escapedPath = path.join(os.tmpdir(), `${probe}.duckdb`);
            try {
               const result = await testConnectionConfig({
                  name: traversalName,
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "probe_db",
                           type: "postgres",
                           postgresConnection: {
                              connectionString:
                                 "postgres://u:p@127.0.0.1:1/mydb",
                           },
                        },
                     ],
                  },
               });

               expect(result.status).toBe("failed");
               expect(result.errorMessage).toContain("Invalid package name");

               const created = await fs
                  .access(escapedPath)
                  .then(() => true)
                  .catch(() => false);
               expect(created).toBe(false);
            } finally {
               await fs.rm(escapedPath, { force: true });
            }
         });

         it("does not read, write, or delete a pre-existing <name>.duckdb in cwd", async () => {
            // Seed a sentinel where a cwd-rooted test would open (and, with the
            // old cleanup, delete) the operator's own database. The temp-dir
            // isolation must leave it byte-for-byte untouched.
            const name = `operator_db_probe_${process.pid}_${Date.now()}`;
            const dbPath = path.join(process.cwd(), `${name}.duckdb`);
            const sentinel = "SENTINEL_DO_NOT_TOUCH";
            await fs.writeFile(dbPath, sentinel);
            try {
               const result = await testConnectionConfig({
                  name,
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "probe_db",
                           type: "postgres",
                           postgresConnection: {
                              connectionString: `postgres://u:p@127.0.0.1:${unreachable.port}/mydb`,
                           },
                        },
                     ],
                  },
               });

               expect(result.status).toBe("failed");
               expect(await fs.readFile(dbPath, "utf-8")).toBe(sentinel);
            } finally {
               await fs.rm(dbPath, { force: true });
            }
         });

         it("does not apply the filename guard to a non-filesystem connection type", async () => {
            // A postgres connection never derives a filename, so a name that
            // wouldn't pass assertSafePackageName must still be testable: the
            // failure is a connection error, not "Invalid package name".
            const result = await testConnectionConfig({
               name: "my prod db",
               type: "postgres",
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 1,
                  userName: "u",
                  password: "p",
                  databaseName: "d",
               },
            });

            expect(result.status).toBe("failed");
            expect(result.errorMessage).not.toContain("Invalid package name");
         });
      });
   });

   describe("SQL injection prevention", () => {
      it("should properly escape special characters in credentials", async () => {
         if (!hasPostgresCredentials()) {
            console.log("Skipping: PostgreSQL credentials not configured");
            return;
         }

         const { malloyConnections } = await createTrackedConnections(
            [
               {
                  name: "duckdb_special_chars",
                  type: "duckdb",
                  duckdbConnection: {
                     attachedDatabases: [
                        {
                           name: "pg_special",
                           type: "postgres",
                           postgresConnection: {
                              host: process.env.POSTGRES_TEST_HOST,
                              port: parseInt(
                                 process.env.POSTGRES_TEST_PORT || "5432",
                              ),
                              userName: process.env.POSTGRES_TEST_USER!,
                              password: process.env.POSTGRES_TEST_PASSWORD!,
                              databaseName: process.env.POSTGRES_TEST_DATABASE,
                           },
                        },
                     ],
                  },
               },
            ],
            testEnvironmentPath,
         );

         const connection = malloyConnections.get(
            "duckdb_special_chars",
         ) as DuckDBConnection;
         createdConnections.push(connection);
         expect(connection).toBeDefined();
      });
   });

   describe("connection attributes", () => {
      it(
         "should return correct attributes for DuckDB connection",
         async () => {
            if (!hasPostgresCredentials()) {
               console.log("Skipping: PostgreSQL credentials not configured");
               return;
            }

            const { apiConnections } = await createTrackedConnections(
               [
                  {
                     name: "duckdb_attrs",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [
                           {
                              name: "pg_attrs",
                              type: "postgres",
                              postgresConnection: {
                                 host: process.env.POSTGRES_TEST_HOST,
                                 port: parseInt(
                                    process.env.POSTGRES_TEST_PORT || "5432",
                                 ),
                                 userName: process.env.POSTGRES_TEST_USER!,
                                 password: process.env.POSTGRES_TEST_PASSWORD!,
                                 databaseName:
                                    process.env.POSTGRES_TEST_DATABASE,
                              },
                           },
                        ],
                     },
                  },
               ],
               testEnvironmentPath,
            );

            const connection = apiConnections[0];
            expect(connection.attributes).toBeDefined();
            expect(connection.attributes?.dialectName).toBe("duckdb");
            expect(typeof connection.attributes?.canPersist).toBe("boolean");
            expect(typeof connection.attributes?.canStream).toBe("boolean");
            expect(typeof connection.attributes?.isPool).toBe("boolean");
         },
         { timeout: 30000 },
      );
   });
});

describe("buildProxiedSslQuery", () => {
   const ORIG_CA = process.env.NODE_EXTRA_CA_CERTS;
   afterEach(() => {
      if (ORIG_CA === undefined) delete process.env.NODE_EXTRA_CA_CERTS;
      else process.env.NODE_EXTRA_CA_CERTS = ORIG_CA;
   });

   it("defaults to no-verify when sslmode is unset (force-SSL target isn't rejected for plaintext)", () => {
      expect(buildProxiedSslQuery("conn")).toBe("?sslmode=no-verify");
   });

   it("returns no-verify for explicit no-verify", () => {
      expect(buildProxiedSslQuery("conn", "no-verify")).toBe(
         "?sslmode=no-verify",
      );
   });

   it("emits an explicit sslmode=disable, never an empty query", () => {
      // Regression: an empty query lets pg fall back to the deployment's PGSSLMODE
      // env, which would verify and fail the 127.0.0.1 hostname check.
      expect(buildProxiedSslQuery("conn", "disable")).toBe("?sslmode=disable");
   });

   it("builds a chain-verifying, hostname-skipped query for verify-ca", () => {
      process.env.NODE_EXTRA_CA_CERTS = "/etc/ssl/certs/rds bundle.pem";
      const q = buildProxiedSslQuery("conn", "verify-ca");
      expect(q).toContain("uselibpqcompat=true");
      expect(q).toContain("sslmode=verify-ca");
      expect(q).toContain(
         `sslrootcert=${encodeURIComponent("/etc/ssl/certs/rds bundle.pem")}`,
      );
   });

   it("throws for verify-ca when no CA bundle is available", () => {
      delete process.env.NODE_EXTRA_CA_CERTS;
      expect(() => buildProxiedSslQuery("conn", "verify-ca")).toThrow(
         /no trusted CA bundle/i,
      );
   });

   it("throws for an unsupported sslmode", () => {
      expect(() => buildProxiedSslQuery("conn", "require")).toThrow(
         /unsupported sslmode/i,
      );
   });

   it("verify-ca connectionString parses to an ssl config (pg-connection-string version guard)", async () => {
      // uselibpqcompat=true (pg-connection-string >= 2.7) is what turns verify-ca
      // into "verify chain, skip hostname". If pg is ever downgraded below that
      // floor, sslmode would be ignored — this guard fails loudly instead.
      const caPath = path.join(os.tmpdir(), `proxy-ca-${process.pid}.pem`);
      await fs.writeFile(
         caPath,
         "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
      );
      process.env.NODE_EXTRA_CA_CERTS = caPath;
      try {
         const q = buildProxiedSslQuery("conn", "verify-ca");
         const { parse } = await import("pg-connection-string");
         const parsed = parse(`postgresql://127.0.0.1:5432/db${q}`);
         expect(parsed.ssl).toBeTruthy();
         expect(typeof parsed.ssl).toBe("object");
      } finally {
         await fs.rm(caPath, { force: true });
      }
   });
});

describe("resolveProxiedTls", () => {
   it("routes verify-full to a raw ssl object with servername = the real host", () => {
      // verify-full (chain + hostname) can't ride the connectionString through a
      // tunnel — it needs ssl.servername set to the real DB host so pg checks the
      // cert's SAN against it, not against the 127.0.0.1 socket address.
      const { query, ssl } = resolveProxiedTls(
         "conn",
         "db.internal.example.com",
         "verify-full",
      );
      expect(query).toBe("");
      expect(ssl).toEqual({
         servername: "db.internal.example.com",
         rejectUnauthorized: true,
      });
   });

   it("throws for verify-full with no host (servername would be undefined)", () => {
      expect(() => resolveProxiedTls("conn", undefined, "verify-full")).toThrow(
         /verify-full.*no host/i,
      );
   });

   it("routes the connectionString-param modes through buildProxiedSslQuery with no ssl object", () => {
      // verify-ca needs a CA bundle to build its query, so set one for the loop.
      const prior = process.env.NODE_EXTRA_CA_CERTS;
      process.env.NODE_EXTRA_CA_CERTS = "/etc/ssl/certs/bundle.pem";
      try {
         for (const mode of ["disable", "no-verify", "verify-ca", undefined]) {
            const { query, ssl } = resolveProxiedTls("conn", "127.0.0.1", mode);
            expect(query).toBe(buildProxiedSslQuery("conn", mode));
            expect(ssl).toBeUndefined();
         }
      } finally {
         if (prior === undefined) delete process.env.NODE_EXTRA_CA_CERTS;
         else process.env.NODE_EXTRA_CA_CERTS = prior;
      }
   });

   it("verify-full: a bare connectionString does not clobber the explicit ssl object (pg merge guard)", async () => {
      // Load-bearing invariant: pg's ConnectionParameters does
      // Object.assign({}, config, parse(connectionString)). A verify-full
      // connectionString carries no sslmode, so pg-connection-string adds no
      // `ssl` key and our explicit { servername, rejectUnauthorized } survives
      // the merge. If a future pg bump changes this — or we accidentally emit an
      // sslmode into the query — this guard fails loudly instead of silently
      // downgrading verify-full.
      const { query, ssl } = resolveProxiedTls(
         "conn",
         "db.internal.example.com",
         "verify-full",
      );
      const { default: ConnectionParameters } = await import(
         "pg/lib/connection-parameters"
      );
      const params = new (ConnectionParameters as unknown as new (
         c: unknown,
      ) => {
         ssl: unknown;
      })({
         connectionString: `postgresql://u:p@127.0.0.1:5432/db${query}`,
         ssl,
      });
      expect(params.ssl).toEqual({
         servername: "db.internal.example.com",
         rejectUnauthorized: true,
      });
   });
});

describe("resolveCloudStorageCredentials", () => {
   const s3 = (
      s3Connection: components["schemas"]["S3Connection"],
   ): AttachedDatabase => ({ name: "root", type: "s3", s3Connection });

   it("requires a key pair when no provider is given", () => {
      expect(() =>
         resolveCloudStorageCredentials(s3({ region: "us-east-1" })),
      ).toThrow(/accessKeyId and secretAccessKey are required for: root/);
   });

   it("requires a key pair under provider 'config'", () => {
      expect(() =>
         resolveCloudStorageCredentials(
            s3({ provider: "config", accessKeyId: "AKIA" }),
         ),
      ).toThrow(/accessKeyId and secretAccessKey are required for: root/);
   });

   it("accepts a keyless connection under provider 'credential_chain'", () => {
      const credentials = resolveCloudStorageCredentials(
         s3({ provider: "credential_chain", region: "eu-west-2" }),
      );
      expect(credentials.provider).toBe("credential_chain");
      expect(credentials.accessKeyId).toBe("");
      expect(credentials.secretAccessKey).toBe("");
      expect(credentials.region).toBe("eu-west-2");
   });

   // A key that is present and unused is a misconfiguration: it reads as the
   // thing granting access while the host role actually does.
   it.each([
      ["accessKeyId", { accessKeyId: "AKIA" }],
      ["secretAccessKey", { secretAccessKey: "shhh" }],
      ["sessionToken", { sessionToken: "token" }],
   ])("rejects a %s supplied alongside 'credential_chain'", (_field, extra) => {
      expect(() =>
         resolveCloudStorageCredentials(
            s3({ provider: "credential_chain", ...extra }),
         ),
      ).toThrow(
         /must not be set when provider is 'credential_chain' for: root/,
      );
   });

   it("rejects a chain named under key-based auth", () => {
      expect(() =>
         resolveCloudStorageCredentials(
            s3({
               accessKeyId: "AKIA",
               secretAccessKey: "shhh",
               chain: "env;instance",
            }),
         ),
      ).toThrow(
         /chain is only valid when provider is 'credential_chain' for: root/,
      );
   });

   it("carries an explicit chain through", () => {
      const credentials = resolveCloudStorageCredentials(
         s3({ provider: "credential_chain", chain: "env;instance" }),
      );
      expect(credentials.chain).toBe("env;instance");
   });

   it("still rejects a missing s3Connection", () => {
      expect(() =>
         resolveCloudStorageCredentials({ name: "root", type: "s3" }),
      ).toThrow(/S3 connection configuration missing for: root/);
   });
});

describe("buildCloudStorageSecretSQL", () => {
   const chainSQL = (
      s3Connection: components["schemas"]["S3Connection"],
   ): string =>
      buildCloudStorageSecretSQL(
         "s3_root",
         resolveCloudStorageCredentials({
            name: "root",
            type: "s3",
            s3Connection,
         }),
      );

   describe("provider 'credential_chain'", () => {
      it("emits PROVIDER credential_chain and no static credential", () => {
         const sql = chainSQL({ provider: "credential_chain" });
         expect(sql).toContain("PROVIDER credential_chain");
         expect(sql).not.toContain("KEY_ID");
         expect(sql).not.toContain("SECRET '");
         expect(sql).not.toContain("SESSION_TOKEN");
      });

      // Omitting CHAIN is not neutral: DuckDB then resolves against `config`
      // alone, a credentials file no container image has.
      it("names Publisher's default chain when the caller gives none", () => {
         expect(chainSQL({ provider: "credential_chain" })).toContain(
            `CHAIN '${DEFAULT_S3_CREDENTIAL_CHAIN}'`,
         );
      });

      it("covers a projected service-account token by default", () => {
         expect(DEFAULT_S3_CREDENTIAL_CHAIN.split(";")).toContain(
            "web_identity",
         );
      });

      it("honours an explicit chain", () => {
         const sql = chainSQL({
            provider: "credential_chain",
            chain: "env;sso",
         });
         expect(sql).toContain("CHAIN 'env;sso'");
         expect(sql).not.toContain(DEFAULT_S3_CREDENTIAL_CHAIN);
      });

      it("falls back to the default chain for a blank one", () => {
         expect(
            chainSQL({ provider: "credential_chain", chain: "   " }),
         ).toContain(`CHAIN '${DEFAULT_S3_CREDENTIAL_CHAIN}'`);
      });

      // The secret holds the credentials the chain resolved, not a live
      // reference to the provider, so without a working REFRESH a serve attach
      // stops reading about an hour after it was created.
      //
      // `auto` is the only value that arms it. The aws extension stores the
      // `refresh_info` that makes a secret refreshable under `if (refresh ==
      // "auto")`, and httpfs declines to refresh a secret that has none, so any
      // other value is accepted and silently does nothing. Asserting the VALUE
      // rather than the presence of the clause is the point: this suite
      // previously required only a `REFRESH` clause and passed against `REFRESH
      // true`, which disables the thing the test is named for.
      it("arms refresh with the only value that enables it", () => {
         const sql = chainSQL({ provider: "credential_chain" });
         expect(sql).toContain("REFRESH 'auto'");
         expect(sql).not.toContain("REFRESH true");
      });

      it("composes with a custom endpoint", () => {
         const sql = chainSQL({
            provider: "credential_chain",
            endpoint: "https://minio.internal:9000",
         });
         expect(sql).toContain("PROVIDER credential_chain");
         expect(sql).toContain("ENDPOINT 'minio.internal:9000'");
         expect(sql).toContain("URL_STYLE 'path'");
         expect(sql).not.toContain("USE_SSL");
         expect(sql).not.toContain("KEY_ID");
      });

      it("refuses a plain http:// endpoint, which would send the host's credentials in cleartext", () => {
         expect(() =>
            chainSQL({
               provider: "credential_chain",
               endpoint: "http://minio.internal:9000",
            }),
         ).toThrow("must use https:// with provider credential_chain");
      });

      it("escapes a chain containing a quote", () => {
         expect(
            chainSQL({ provider: "credential_chain", chain: "en'v" }),
         ).toContain("CHAIN 'en''v'");
      });
   });

   // The regression guard for the three pre-existing shapes. Asserted as whole
   // statements, not substrings: chain auth added a branch ahead of these, and
   // the point is that nothing downstream of it moved.
   describe("key-based shapes are unchanged", () => {
      const keys = { accessKeyId: "AKIA", secretAccessKey: "shhh" };

      it("plain", () => {
         expect(chainSQL({ ...keys, region: "us-west-2" })).toBe(`
            CREATE OR REPLACE SECRET s3_root (
               TYPE s3,
               KEY_ID 'AKIA',
               SECRET 'shhh',
               REGION 'us-west-2'
            );
         `);
      });

      it("custom endpoint", () => {
         expect(
            chainSQL({
               ...keys,
               region: "us-west-2",
               endpoint: "mi.no",
            }),
         ).toBe(`
            CREATE OR REPLACE SECRET s3_root (
               TYPE s3,
               KEY_ID 'AKIA',
               SECRET 'shhh',
               REGION 'us-west-2',
               ENDPOINT 'mi.no',
               URL_STYLE 'path'
            );
         `);
      });

      // DuckDB's ENDPOINT takes no scheme: given one, it requested
      // `https://https://mi.no/…`. An https:// endpoint now writes the same
      // secret a bare one always did.
      it("custom endpoint written with https:// gives the bare endpoint's secret", () => {
         expect(
            chainSQL({
               ...keys,
               region: "us-west-2",
               endpoint: "https://mi.no/",
            }),
         ).toBe(chainSQL({ ...keys, region: "us-west-2", endpoint: "mi.no" }));
      });

      // The endpoint arm used to drop the token, so a temporary key pair behind
      // an endpoint listed fine (the SDK sent it) and failed every DuckDB read.
      it("custom endpoint with a session token keeps the token", () => {
         expect(
            chainSQL({
               ...keys,
               region: "us-west-2",
               endpoint: "mi.no",
               sessionToken: "tok",
            }),
         ).toBe(`
            CREATE OR REPLACE SECRET s3_root (
               TYPE s3,
               KEY_ID 'AKIA',
               SECRET 'shhh',
               REGION 'us-west-2',
               ENDPOINT 'mi.no',
               URL_STYLE 'path',
               SESSION_TOKEN 'tok'
            );
         `);
      });

      it("custom endpoint written with http:// turns TLS off", () => {
         expect(
            chainSQL({
               ...keys,
               region: "us-west-2",
               endpoint: "http://minio:9000",
            }),
         ).toBe(`
            CREATE OR REPLACE SECRET s3_root (
               TYPE s3,
               KEY_ID 'AKIA',
               SECRET 'shhh',
               REGION 'us-west-2',
               ENDPOINT 'minio:9000',
               URL_STYLE 'path',
               USE_SSL false
            );
         `);
      });

      it("session token", () => {
         expect(chainSQL({ ...keys, region: "us-west-2", sessionToken: "tok" }))
            .toBe(`
            CREATE OR REPLACE SECRET s3_root (
               TYPE s3,
               KEY_ID 'AKIA',
               SECRET 'shhh',
               REGION 'us-west-2',
               SESSION_TOKEN 'tok'
            );
         `);
      });

      it("omitted provider takes the plain shape, not the chain one", () => {
         const sql = chainSQL({ ...keys });
         expect(sql).not.toContain("PROVIDER");
         expect(sql).toContain("KEY_ID 'AKIA'");
      });

      it("gcs is untouched by the S3 provider selector", () => {
         const sql = buildCloudStorageSecretSQL(
            "gcs_root",
            resolveCloudStorageCredentials({
               name: "root",
               type: "gcs",
               gcsConnection: { keyId: "GOOG", secret: "shhh" },
            }),
         );
         expect(sql).toBe(`
         CREATE OR REPLACE SECRET gcs_root (
            TYPE gcs,
            KEY_ID 'GOOG',
            SECRET 'shhh'
         );
      `);
      });
   });
});

// The attach run is cached per connection object so concurrent lookups share one
// ATTACH. Caching a REJECTED run is different: every attach handler reaches the
// network, so one blip would otherwise be replayed for the life of the process.
describe("attach retry after a transient failure", () => {
   const envPath = path.join(process.cwd(), "test-attach-retry");

   beforeEach(async () => {
      await fs.mkdir(envPath, { recursive: true });
   });
   afterEach(async () => {
      sinon.restore();
      await fs.rm(envPath, { recursive: true, force: true }).catch(() => {});
   });

   it("retries the attach on a later lookup instead of replaying the error", async () => {
      let secretAttempts = 0;
      sinon
         .stub(DuckDBConnection.prototype, "runSQL")
         .callsFake(async (sql: string) => {
            if (/CREATE OR REPLACE SECRET/i.test(String(sql))) {
               secretAttempts += 1;
               if (secretAttempts === 1) {
                  throw new Error("temporary failure in name resolution");
               }
            }
            return { rows: [] } as never;
         });

      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "duckdb_retry",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        name: "root",
                        type: "s3",
                        s3Connection: { provider: "credential_chain" },
                     },
                  ],
               },
            },
         ] as never,
         envPath,
      );

      await expect(
         config.malloyConfig.connections.lookupConnection("duckdb_retry"),
      ).rejects.toThrow(/temporary failure in name resolution/);

      // The retry is the point: a second lookup must run the attach again.
      await config.malloyConfig.connections.lookupConnection("duckdb_retry");
      expect(secretAttempts).toBe(2);

      await config.releaseConnections().catch(() => {});
   });
});

describe("isExpiredCredentialError", () => {
   it("matches an expired credential and nothing else", () => {
      // The remedy this gates -- re-resolve and retry -- is right for a credential
      // that aged out and wrong for one that was never valid: retrying a bad key
      // hides a misconfiguration behind a silent second attempt.
      expect(
         isExpiredCredentialError(
            new Error(
               "HTTP 400 ... ExpiredToken: The provided token has expired.",
            ),
         ),
      ).toBe(true);
      expect(
         isExpiredCredentialError(new Error("InvalidAccessKeyId: no such key")),
      ).toBe(false);
      expect(
         isExpiredCredentialError(new Error("AccessDenied: not authorized")),
      ).toBe(false);
      expect(
         isExpiredCredentialError(new Error("HTTP 404 no such bucket")),
      ).toBe(false);
      expect(isExpiredCredentialError(undefined)).toBe(false);
      expect(isExpiredCredentialError("ExpiredToken as a bare string")).toBe(
         true,
      );
   });
});

/**
 * The connection test resolves every failure into a ConnectionStatus rather than
 * throwing, so this function -- not the controller's catch -- is what decides
 * whether a credential reaches the caller. Pinned here for that reason.
 *
 * Driven with the driver text rather than through a live attempt: which message
 * a driver produces depends on how far it gets, and the ones reachable against
 * an unroutable host fail before they embed anything. A test that asserted on
 * those would pass whether or not the redaction ran.
 *
 * Values below are generated fixtures, never real credentials.
 */
describe("redactTestFailure", () => {
   const PG_PASSWORD = "pg-password-sentinel-9ty9u5";
   const SSH_KEY = "ssh-private-key-sentinel-0uz0v6";

   const config = {
      name: "analytics",
      type: "postgres",
      postgresConnection: {
         host: "db.internal",
         userName: "analytics_ro",
         password: PG_PASSWORD,
      },
      proxy: { type: "ssh", ssh: { host: "bastion", privateKey: SSH_KEY } },
   };

   it("removes the exact credential values this request supplied", () => {
      const msg =
         `connection failed for postgres://analytics_ro:${PG_PASSWORD}@db.internal:5432/a` +
         ` using key ${SSH_KEY}`;
      const out = redactTestFailure(msg, config);
      expect(out).not.toContain(PG_PASSWORD);
      expect(out).not.toContain(SSH_KEY);
      // The non-secret half is what makes the failure diagnosable.
      expect(out).toContain("db.internal");
      expect(out).toContain("analytics_ro");
   });

   it("still redacts a credential the config did not carry", () => {
      // The value pass cannot see this one; the shape pass is the backstop.
      const out = redactTestFailure(
         'auth failed: {"accessToken":"token-sentinel-1va1w7"}',
         config,
      );
      expect(out).not.toContain("token-sentinel-1va1w7");
   });

   it("removes a SQL Server service principal's client secret", () => {
      // A clientSecret has no recognizable shape, so only the value pass,
      // keyed on `secret` in the field name, can remove it.
      const CLIENT_SECRET = "Xq8~entra-client-secret-sentinel-4hb4";
      const out = redactTestFailure(
         `AADSTS7000215: Invalid client secret provided: ${CLIENT_SECRET} for app client-1`,
         {
            name: "fabric",
            type: "sqlserver",
            sqlserverConnection: {
               server: "ws.datawarehouse.fabric.microsoft.com",
               authentication: "azure-service-principal",
               tenantId: "tenant-1",
               clientId: "client-1",
               clientSecret: CLIENT_SECRET,
            },
         },
      );
      expect(out).not.toContain(CLIENT_SECRET);
      expect(out).toContain("client-1");
   });

   it("leaves a failure carrying no credential untouched", () => {
      const msg = "getaddrinfo ENOTFOUND db.internal";
      expect(redactTestFailure(msg, config)).toBe(msg);
   });
});

describe("redactLookupFailure", () => {
   it("masks the credential values the connection is configured with, as the connection test does, and keeps the error", () => {
      const config: ApiConnection = {
         name: "pg",
         type: "postgres",
         postgresConnection: {
            host: "db.internal",
            userName: "u",
            password: "hunter2-not-a-shape",
         },
      };
      const error = new TypeError(
         "could not connect to db.internal: auth hunter2-not-a-shape refused",
      );
      const redacted = redactLookupFailure(error, config);
      expect(redacted).toBe(error);
      expect((redacted as Error).message).toBe(
         "could not connect to db.internal: auth *** refused",
      );
   });

   it("masks them in the stack and in every cause, and keeps the causes", () => {
      const password = "hunter2-not-a-shape";
      const config = {
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "db.internal", userName: "u", password },
      };
      const failure = (message: string, cause?: unknown) => {
         const e = new Error(`${message}: ${password}`, { cause });
         // Read once, as a logger would: it keeps the message it was read with.
         expect(e.stack).toContain(password);
         return e;
      };
      const root = failure("driver", `login failed for u:${password}`);
      const middle = failure("pool", root);
      const error = failure("open", middle);

      expect(redactLookupFailure(error, config)).toBe(error);
      expect(error.cause).toBe(middle);
      expect(middle.cause).toBe(root);
      expect(root.cause).toBe("login failed for u:***");
      expect(root.message).toBe("driver: ***");
      for (const e of [error, middle, root]) {
         expect(`${e.message}\n${e.stack}`).not.toContain(password);
      }

      // A cause that leads back to its own error ends the walk.
      const loop = failure("loop");
      loop.cause = loop;
      expect((redactLookupFailure(loop, config) as Error).message).toBe(
         "loop: ***",
      );
   });

   it("answers a frozen error as a masked copy that classifies the same", () => {
      const password = "hunter2-not-a-shape";
      const config = {
         name: "pg",
         type: "postgres",
         postgresConnection: { host: "db.internal", userName: "u", password },
      };
      const refused = (code: string, cause?: unknown) =>
         Object.freeze(
            Object.assign(new TypeError(`refused ${password}`, { cause }), {
               code,
            }),
         );
      const root = refused("ECONNREFUSED");
      const open = new Error("open", { cause: root });
      expect(redactLookupFailure(open, config)).toBe(open);
      const frozen = refused("ETIMEDOUT", open);
      const masked = redactLookupFailure(frozen, config) as Error;

      expect(masked).toBeInstanceOf(TypeError);
      expect(masked).toMatchObject({
         message: "refused ***",
         code: "ETIMEDOUT",
      });
      expect(masked.cause).toBe(open);
      expect(open.cause).toBeInstanceOf(TypeError);
      expect(open.cause).toMatchObject({
         message: "refused ***",
         code: "ECONNREFUSED",
      });
      for (const e of [masked, open.cause as Error]) {
         expect(e.stack).toContain("refused ***");
         expect(e.stack).not.toContain(password);
      }
   });

   it("leaves an error with no configured connection as it is", () => {
      const error = new Error("hunter2-not-a-shape");
      expect((redactLookupFailure(error, undefined) as Error).message).toBe(
         "hunter2-not-a-shape",
      );
   });
});

describe("environment connection lookup for a connection the environment does not have", () => {
   it("raises UnconfiguredConnectionError naming the connections it does have, and still resolves a configured one", async () => {
      // The staging case: a model loaded while `bq_demo` existed, then the
      // connection was deleted. Malloy's own lookup throws a plain Error.
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "present",
               type: "postgres",
               postgresConnection: { host: "127.0.0.1", userName: "x" },
            },
         ],
         "/tmp",
      );
      try {
         const missing = await config.malloyConfig.connections
            .lookupConnection("bq_demo")
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expect(missing).toBeInstanceOf(UnconfiguredConnectionError);
         expect((missing as Error).message).toBe(
            `No connection named "bq_demo" found in config; the connections configured here are "present", and each package's own "duckdb"`,
         );
         expect(
            await config.malloyConfig.connections.lookupConnection("present"),
         ).toBeDefined();
      } finally {
         await config.releaseConnections();
      }
   });
});

describe("environment lookup of a plain DuckDB connection", () => {
   it("answers every lookup, named or not, with one wrapper that the release closes", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      });
      const envPath = await fs.mkdtemp(path.join(os.tmpdir(), "plain-duck-"));
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "plain",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            },
         ],
         envPath,
      );
      try {
         const named =
            await config.malloyConfig.connections.lookupConnection("plain");
         expect(
            await config.malloyConfig.connections.lookupConnection("plain"),
         ).toBe(named);
         expect(await config.malloyConfig.connections.lookupConnection()).toBe(
            named,
         );
         expect(named).toBeInstanceOf(DuckDBConnection);
         await config.releaseConnections();
         await expect(named.runSQL("SELECT 1")).rejects.toThrow(/closed/);
      } finally {
         await config.releaseConnections().catch(() => {});
         restore();
         await fs.rm(envPath, { recursive: true, force: true });
      }
   });
});

describe("environment connection lookup for a proxied Postgres connection", () => {
   const proxied = (): ApiConnection => ({
      name: "pg_tunneled",
      type: "postgres",
      postgresConnection: {
         host: "db.internal",
         port: 5432,
         userName: "u",
         password: "p",
         databaseName: "d",
      },
      proxy: {
         type: "ssh",
         ssh: {
            host: "bastion",
            username: "u",
            privateKey: "key",
            hostKey: "AAAA",
         },
      },
   });

   // A scripted tunnel: `die()` is the tunnel dying on its own.
   const tunnels = () => {
      const opened: {
         endpoint: ProxyEndpoint;
         die: () => void;
         close: ReturnType<typeof mock>;
      }[] = [];
      const open = async (): Promise<ProxyEndpoint> => {
         const listeners: ((cause?: Error) => void)[] = [];
         const close = mock(async () => {});
         const endpoint: ProxyEndpoint = {
            host: "127.0.0.1",
            port: 40000 + opened.length,
            close,
            onClose: (listener) => listeners.push(listener),
         };
         opened.push({
            endpoint,
            close,
            die: () => listeners.forEach((l) => l(new Error("ssh gone"))),
         });
         return endpoint;
      };
      return { opened, open };
   };

   let infoSpy: ReturnType<typeof spyOn<typeof logger, "info">>;
   beforeEach(() => {
      infoSpy = spyOn(logger, "info").mockImplementation(() => logger);
   });
   afterEach(() => infoSpy.mockRestore());

   const build = (open: () => Promise<ProxyEndpoint>) =>
      buildEnvironmentMalloyConfig([proxied()], "/tmp", false, {
         openProxy: open,
      });
   const lookup = (config: ReturnType<typeof build>) =>
      config.malloyConfig.connections.lookupConnection("pg_tunneled");

   it("puts a tunnelled connection and its catalog connection under the broker through its one tunnel, without running a query (f)", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      try {
         const connection = (await lookup(
            config,
         )) as unknown as PooledPostgresConnection;
         await connection.getPool();
         const entry = sessionBroker()
            .connectionStatus()
            .find((c) => c.connection === "pg_tunneled");
         expect(entry?.sessions).toMatchObject({
            query: { size: 4, open: 0 },
            catalog: { query: { size: 4, open: 0 } },
         });
         // The catalog connection logs in through the same endpoint: no
         // second tunnel.
         expect(opened).toHaveLength(1);
      } finally {
         await config.releaseConnections();
      }
      // It closes inside the connection's drain.
      expect(
         sessionBroker()
            .connectionStatus()
            .some((c) => c.connection === "pg_tunneled"),
      ).toBe(false);
   });

   it("rebuilds the tunnel on the next lookup after it dies", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      try {
         const first = await lookup(config);
         expect(await lookup(config)).toBe(first);
         const closeFirst = spyOn(first, "close");
         opened[0].die();
         const second = await lookup(config);
         expect(opened).toHaveLength(2);
         expect(second).not.toBe(first);
         expect(closeFirst).toHaveBeenCalledTimes(1);
         expect(opened[0].close).toHaveBeenCalledTimes(1);
      } finally {
         await config.releaseConnections();
      }
   });

   it("shares one rebuild between concurrent lookups after an eviction", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      try {
         await lookup(config);
         opened[0].die();
         const [a, b] = await Promise.all([lookup(config), lookup(config)]);
         expect(a).toBe(b);
         expect(opened).toHaveLength(2);
      } finally {
         await config.releaseConnections();
      }
   });

   it("ignores a close from a superseded tunnel", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      try {
         await lookup(config);
         opened[0].die();
         const second = await lookup(config);
         opened[0].die();
         expect(await lookup(config)).toBe(second);
         expect(opened).toHaveLength(2);
         expect(opened[1].close).not.toHaveBeenCalled();
      } finally {
         await config.releaseConnections();
      }
   });

   it("releases an evicted connection's replacement without closing anything twice", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      const first = await lookup(config);
      const closeFirst = spyOn(first, "close");
      opened[0].die();
      await lookup(config);
      await config.releaseConnections();
      expect(closeFirst).toHaveBeenCalledTimes(1);
      expect(opened[0].close).toHaveBeenCalledTimes(1);
      expect(opened[1].close).toHaveBeenCalledTimes(1);
   });

   it("waits for an evicted connection's close before release resolves", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      const first = await lookup(config);
      let finishClose!: () => void;
      spyOn(first, "close").mockImplementation(
         () => new Promise<void>((res) => (finishClose = res)),
      );
      opened[0].die();
      let released = false;
      const release = config.releaseConnections().then(() => {
         released = true;
      });
      await new Promise((res) => setTimeout(res, 20));
      expect(released).toBe(false);
      finishClose();
      await release;
      expect(released).toBe(true);
   });

   it(
      "recovers on the next query after the SSH tunnel to a real Postgres drops",
      async () => {
         if (!hasPostgresCredentials()) {
            console.log("Skipping: PostgreSQL credentials not configured");
            return;
         }
         const bastion = await startSshServer({});
         const fields = {
            host: process.env.POSTGRES_TEST_HOST,
            port: parseInt(process.env.POSTGRES_TEST_PORT || "5432"),
            userName: process.env.POSTGRES_TEST_USER!,
            password: process.env.POSTGRES_TEST_PASSWORD!,
            databaseName: process.env.POSTGRES_TEST_DATABASE,
            // The test server has no TLS, and a proxied default demands it.
            sslmode: "disable" as const,
         };
         const config = buildEnvironmentMalloyConfig(
            [
               {
                  name: "pg_tunneled",
                  type: "postgres",
                  postgresConnection: fields,
                  proxy: {
                     type: "ssh",
                     ssh: {
                        host: "127.0.0.1",
                        port: bastion.port,
                        username: "testuser",
                        privateKey: clientPrivatePem,
                        hostKey: bastion.hostKeyBase64,
                     },
                  },
               },
            ],
            "/tmp",
         );
         const sql = "SELECT row_to_json(t) AS row FROM (SELECT 1 AS ok) t";
         try {
            const first = await lookup(config);
            expect((await first.runSQL(sql)).rows[0]).toEqual({ ok: 1 });

            bastion.destroySockets();
            // A dropped session is noticed on the client's next write (here a
            // query; idle, the keepalive), so the query on it fails first.
            const started = Date.now();
            await expect(first.runSQL(sql)).rejects.toThrow();
            expect(Date.now() - started).toBeLessThan(10_000);
            let second = first;
            expect(
               await pollUntil(async () => {
                  second = await lookup(config);
                  return second !== first;
               }, 5_000),
            ).toBe(true);
            expect((await second.runSQL(sql)).rows[0]).toEqual({ ok: 1 });
         } finally {
            await config.releaseConnections();
            await closeQuietly(() => bastion.close());
         }
      },
      { timeout: 30000 },
   );

   it("does not double-end a pool when release races an eviction", async () => {
      const { opened, open } = tunnels();
      const config = build(open);
      const first = await lookup(config);
      const closeFirst = spyOn(first, "close");
      const release = config.releaseConnections();
      opened[0].die();
      await release;
      expect(closeFirst).toHaveBeenCalledTimes(1);
   });
});

describe("buildPgConnectionString", () => {
   const fields = {
      host: "db.example.com",
      port: 5432,
      databaseName: "lake",
      userName: "u",
      password: "p",
   };
   let previousPgSslMode: string | undefined;
   beforeEach(() => {
      previousPgSslMode = process.env.PGSSLMODE;
      delete process.env.PGSSLMODE;
   });
   afterEach(() => {
      if (previousPgSslMode === undefined) delete process.env.PGSSLMODE;
      else process.env.PGSSLMODE = previousPgSslMode;
   });

   it("builds a DuckLake catalog's string without its statement timeout, and with no sslmode when neither it nor PGSSLMODE sets one", () => {
      expect(
         buildPgConnectionString(
            { ...fields, statementTimeoutMilliseconds: 5000 },
            { name: "lake", applyConnectionOptions: false },
         ),
      ).toBe("host=db.example.com port=5432 dbname=lake user=u password=p");
   });

   describe("a DuckLake catalog given as fields", () => {
      // The worker's PGSSLMODE=allow makes libpq try plaintext first; a server
      // that requires TLS refuses and logs each refusal.
      beforeEach(() => {
         process.env.PGSSLMODE = "allow";
      });

      it("takes its own sslmode over the deployment PGSSLMODE", () => {
         expect(
            buildPgConnectionString(
               { ...fields, sslmode: "no-verify" },
               { name: "lake", applyConnectionOptions: false },
            ),
         ).toBe(
            "host=db.example.com port=5432 dbname=lake user=u password=p sslmode=require",
         );
         const verifyFull = buildPgConnectionString(
            { ...fields, sslmode: "verify-full" },
            { name: "lake", applyConnectionOptions: false },
         );
         expect(verifyFull).toContain("sslmode=verify-full");
         expect(verifyFull).toContain("sslrootcert=");
         expect(verifyFull).not.toContain("sslmode=allow");
      });

      it("gets no statement timeout, whatever the connection sets", () => {
         expect(
            buildPgConnectionString(
               {
                  ...fields,
                  sslmode: "no-verify",
                  statementTimeoutMilliseconds: 5000,
               },
               { name: "lake", applyConnectionOptions: false },
            ),
         ).not.toContain("statement_timeout");
      });

      it("takes its own disable over the deployment PGSSLMODE", () => {
         expect(
            buildPgConnectionString(
               { ...fields, sslmode: "disable" },
               { name: "lake", applyConnectionOptions: false },
            ),
         ).toBe(
            "host=db.example.com port=5432 dbname=lake user=u password=p sslmode=disable",
         );
      });

      it("falls back to the deployment PGSSLMODE when it sets no sslmode", () => {
         expect(
            buildPgConnectionString(fields, {
               name: "lake",
               applyConnectionOptions: false,
            }),
         ).toBe(
            "host=db.example.com port=5432 dbname=lake user=u password=p sslmode=allow",
         );
      });
   });

   it("gives an attached database its statement timeout and its own sslmode", () => {
      process.env.PGSSLMODE = "disable";
      expect(
         buildPgConnectionString(
            {
               ...fields,
               sslmode: "no-verify",
               statementTimeoutMilliseconds: 5000,
            },
            { name: "pg_att", applyConnectionOptions: true },
         ),
      ).toBe(
         "host=db.example.com port=5432 dbname=lake user=u password=p options='-c statement_timeout=5000' sslmode=require",
      );
   });

   it("falls back to the deployment PGSSLMODE when an attached database sets no sslmode", () => {
      process.env.PGSSLMODE = "require";
      expect(
         buildPgConnectionString(fields, {
            name: "pg_att",
            applyConnectionOptions: true,
         }),
      ).toBe(
         "host=db.example.com port=5432 dbname=lake user=u password=p sslmode=require",
      );
   });

   it("appends the statement timeout to a URI connectionString as a query parameter", () => {
      expect(
         buildPgConnectionString(
            {
               connectionString:
                  "postgresql://u:p@db.example.com/lake?sslmode=require",
               statementTimeoutMilliseconds: 5000,
            },
            { name: "pg_att", applyConnectionOptions: true },
         ),
      ).toBe(
         "postgresql://u:p@db.example.com/lake?sslmode=require&options=-c%20statement_timeout%3D5000",
      );
   });

   it("appends the statement timeout to a keyword connectionString as an options pair", () => {
      expect(
         buildPgConnectionString(
            {
               connectionString: "host=db.example.com dbname=lake",
               statementTimeoutMilliseconds: 5000,
            },
            { name: "pg_att", applyConnectionOptions: true },
         ),
      ).toBe(
         "host=db.example.com dbname=lake options='-c statement_timeout=5000'",
      );
   });

   it.each([
      [
         "a URI",
         "postgresql://u:p@db.example.com/lake?options=-c%20search_path%3Danalytics&sslmode=require",
         "postgresql://u:p@db.example.com/lake?options=-c%20search_path%3Danalytics%20-c%20statement_timeout%3D5000&sslmode=require",
      ],
      [
         "a keyword string with a quoted value",
         "host=db.example.com dbname=lake options='-c search_path=analytics'",
         "host=db.example.com dbname=lake options='-c search_path=analytics -c statement_timeout=5000'",
      ],
      [
         "a keyword string with an unquoted value",
         "host=db.example.com options=-csearch_path=analytics dbname=lake",
         "host=db.example.com options='-csearch_path=analytics -c statement_timeout=5000' dbname=lake",
      ],
   ])(
      "merges the statement timeout into %s connectionString's existing options",
      (_shape, connectionString, expected) => {
         const warn = sinon.stub(logger, "warn");
         try {
            expect(
               buildPgConnectionString(
                  { connectionString, statementTimeoutMilliseconds: 5000 },
                  { name: "pg_att", applyConnectionOptions: true },
               ),
            ).toBe(expected);
            expect(warn.called).toBe(false);
         } finally {
            warn.restore();
         }
      },
   );

   it.each([
      [
         "a URI",
         "postgresql://u:p@db.example.com/lake?options=-c%20statement_timeout%3D100%20-c%20search_path%3Danalytics",
         "postgresql://u:p@db.example.com/lake?options=-c%20search_path%3Danalytics%20-c%20statement_timeout%3D5000",
      ],
      [
         "a keyword string",
         "host=db.example.com options='-c statement_timeout=100 --search_path=analytics -cstatement_timeout=200 --statement-timeout=300'",
         "host=db.example.com options='--search_path=analytics -c statement_timeout=5000'",
      ],
   ])(
      "replaces a statement_timeout already in %s connectionString's options and warns",
      (_shape, connectionString, expected) => {
         const warn = sinon.stub(logger, "warn");
         try {
            expect(
               buildPgConnectionString(
                  { connectionString, statementTimeoutMilliseconds: 5000 },
                  { name: "pg_att", applyConnectionOptions: true },
               ),
            ).toBe(expected);
            expect(warn.calledOnce).toBe(true);
            expect(warn.firstCall.args[0] as unknown).toBe(
               "Connection 'pg_att' sets statementTimeoutMilliseconds and its connectionString's options also set statement_timeout; statementTimeoutMilliseconds applies.",
            );
         } finally {
            warn.restore();
         }
      },
   );

   describe("sslmode=no-verify in a raw connectionString", () => {
      const build = (connectionString: string) =>
         buildPgConnectionString(
            { connectionString },
            { name: "pg_att", applyConnectionOptions: true },
         );

      it("rewrites a URI's no-verify to require, which libpq understands", () => {
         expect(
            build("postgresql://u:p@db.example.com/lake?sslmode=no-verify"),
         ).toBe("postgresql://u:p@db.example.com/lake?sslmode=require");
         expect(
            build(
               "postgres://u:p@db/lake?application_name=a&sslmode=no-verify&x=y",
            ),
         ).toBe(
            "postgres://u:p@db/lake?application_name=a&sslmode=require&x=y",
         );
      });

      it("rewrites a keyword/value string's no-verify, quoted or not, and leaves the rest alone", () => {
         expect(
            build("host=db.example.com dbname=lake sslmode=no-verify user=u"),
         ).toBe("host=db.example.com dbname=lake sslmode=require user=u");
         expect(build("host=db sslmode = 'no-verify'")).toBe(
            "host=db sslmode=require",
         );
      });

      it("does not treat a Unicode space as a pair separator, as libpq does not", () => {
         const raw =
            "host=db password=a\u2003sslmode=no-verify sslmode=disable";
         expect(build(raw)).toBe(raw);
      });

      it("rewrites no-verify alongside adding the statement timeout", () => {
         expect(
            buildPgConnectionString(
               {
                  connectionString: "host=db sslmode=no-verify",
                  statementTimeoutMilliseconds: 5000,
               },
               { name: "pg_att", applyConnectionOptions: true },
            ),
         ).toBe("host=db sslmode=require options='-c statement_timeout=5000'");
      });

      it("leaves every other sslmode, and a string without one, unchanged", () => {
         for (const mode of [
            "disable",
            "allow",
            "prefer",
            "require",
            "verify-ca",
            "verify-full",
         ]) {
            expect(build(`postgresql://u:p@db/lake?sslmode=${mode}`)).toBe(
               `postgresql://u:p@db/lake?sslmode=${mode}`,
            );
            expect(build(`host=db sslmode=${mode}`)).toBe(
               `host=db sslmode=${mode}`,
            );
         }
         expect(build("postgresql://u:p@db/lake")).toBe(
            "postgresql://u:p@db/lake",
         );
         expect(build("postgresql://u:p@db/no-verify?sslmode=require")).toBe(
            "postgresql://u:p@db/no-verify?sslmode=require",
         );
      });

      it("rewrites no-verify in a DuckLake catalog's string too, without the connection's own options", () => {
         expect(
            buildPgConnectionString(
               {
                  connectionString: "host=db sslmode=no-verify",
                  statementTimeoutMilliseconds: 5000,
               },
               { name: "lake", applyConnectionOptions: false },
            ),
         ).toBe("host=db sslmode=require");
      });

      describe("node-pg-only URI params libpq rejects", () => {
         const u = "postgresql://u:p@db/lake";

         it("drops uselibpqcompat", () => {
            expect(build(`${u}?uselibpqcompat=true&sslmode=require`)).toBe(
               `${u}?sslmode=require`,
            );
         });

         it("drops ssl beside an sslmode, in either order, so it cannot downgrade verify-full", () => {
            for (const ssl of ["ssl=1", "ssl=true"]) {
               expect(build(`${u}?sslmode=verify-full&${ssl}`)).toBe(
                  `${u}?sslmode=verify-full`,
               );
               expect(build(`${u}?${ssl}&sslmode=verify-full`)).toBe(
                  `${u}?sslmode=verify-full`,
               );
            }
         });

         it("respells ssl when there is no sslmode", () => {
            expect(build(`${u}?ssl=no-verify`)).toBe(`${u}?sslmode=require`);
            expect(build(`${u}?ssl=1`)).toBe(`${u}?ssl=true`);
            expect(build(`${u}?ssl=true`)).toBe(`${u}?ssl=true`);
            expect(build(`${u}?ssl=0`)).toBe(`${u}?sslmode=disable`);
         });

         it("drops ssl=0 rather than disabling TLS when a cert param is present", () => {
            expect(build(`${u}?ssl=0&sslrootcert=x`)).toBe(
               `${u}?sslrootcert=x`,
            );
         });

         it("leaves a keyword/value string's ssl alone", () => {
            expect(build("host=db ssl=1")).toBe("host=db ssl=1");
         });
      });

      describe("with PGSSLMODE=no-verify in the deployment", () => {
         beforeEach(() => {
            process.env.PGSSLMODE = "no-verify";
         });

         it("adds sslmode=require to a string that sets none, URI or keyword/value", () => {
            for (const applyConnectionOptions of [true, false]) {
               const build2 = (connectionString: string) =>
                  buildPgConnectionString(
                     { connectionString },
                     { name: "pg_att", applyConnectionOptions },
                  );
               expect(build2("postgresql://u:p@db/lake")).toBe(
                  "postgresql://u:p@db/lake?sslmode=require",
               );
               expect(build2("postgresql://u:p@db/lake?x=y")).toBe(
                  "postgresql://u:p@db/lake?x=y&sslmode=require",
               );
               expect(build2("host=db dbname=lake")).toBe(
                  "host=db dbname=lake sslmode=require",
               );
            }
         });

         it("leaves a string that names a libpq service alone", () => {
            expect(build("postgresql://db/lake?service=prod")).toBe(
               "postgresql://db/lake?service=prod",
            );
            expect(build("service=prod dbname=lake")).toBe(
               "service=prod dbname=lake",
            );
         });

         it("adds exactly one sslmode when ssl=0 is respelled", () => {
            expect(build("postgresql://u:p@db/lake?ssl=0")).toBe(
               "postgresql://u:p@db/lake?sslmode=disable",
            );
         });

         it("leaves a string alone when the deployment sets PGSERVICE", () => {
            const previous = process.env.PGSERVICE;
            process.env.PGSERVICE = "prod";
            try {
               expect(build("postgresql://u:p@db/lake")).toBe(
                  "postgresql://u:p@db/lake",
               );
            } finally {
               if (previous === undefined) delete process.env.PGSERVICE;
               else process.env.PGSERVICE = previous;
            }
         });

         it("leaves a string that sets its own sslmode to that sslmode", () => {
            expect(build("postgresql://u:p@db/lake?sslmode=verify-full")).toBe(
               "postgresql://u:p@db/lake?sslmode=verify-full",
            );
            expect(build("host=db sslmode=disable")).toBe(
               "host=db sslmode=disable",
            );
         });
      });
   });

   it("maps the PGSSLMODE fallback no-verify to require, not plaintext", () => {
      process.env.PGSSLMODE = "no-verify";
      expect(
         buildPgConnectionString(fields, {
            name: "pg_att",
            applyConnectionOptions: true,
         }),
      ).toBe(
         "host=db.example.com port=5432 dbname=lake user=u password=p sslmode=require",
      );
   });

   it("leaves a connectionString's sslmode alone and warns that the field was ignored", () => {
      const warn = sinon.stub(logger, "warn");
      try {
         expect(
            buildPgConnectionString(
               {
                  connectionString: "postgresql://u:p@db.example.com/lake",
                  sslmode: "verify-full",
               },
               { name: "pg_att", applyConnectionOptions: true },
            ),
         ).toBe("postgresql://u:p@db.example.com/lake");
         expect(warn.calledOnce).toBe(true);
         expect(warn.firstCall.args[0] as unknown).toBe(
            "Connection 'pg_att' sets both postgresConnection.sslmode and connectionString; " +
               "sslmode is ignored and the connectionString's own sslmode applies.",
         );
      } finally {
         warn.restore();
      }
   });
});

describe("buildCloudStorageSecretSQL — scope", () => {
   const base = { accessKeyId: "AK", secretAccessKey: "SK", region: "r" };

   it("adds SCOPE as a list to the S3 chain, S3 key and GCS arms", () => {
      const chain = buildCloudStorageSecretSQL("s", {
         type: "s3",
         ...base,
         provider: "credential_chain",
         scope: ["s3://b/p/main/", "s3://b/p/extra_a/"],
      });
      const key = buildCloudStorageSecretSQL("s", {
         type: "s3",
         ...base,
         scope: ["s3://b/p/main/", "s3://b/p/extra_a/"],
      });
      const gcs = buildCloudStorageSecretSQL("s", {
         type: "gcs",
         ...base,
         scope: ["gs://b/p/main/", "gs://b/p/extra_a/"],
      });
      expect(chain).toContain("PROVIDER credential_chain");
      expect(chain).toContain("SCOPE ['s3://b/p/main/', 's3://b/p/extra_a/']");
      expect(key).toContain("SCOPE ['s3://b/p/main/', 's3://b/p/extra_a/']");
      expect(gcs).toContain("SCOPE ['gs://b/p/main/', 'gs://b/p/extra_a/']");
   });

   it("emits the list form for a single prefix", () => {
      expect(
         buildCloudStorageSecretSQL("s", {
            type: "s3",
            ...base,
            scope: ["s3://b/p/"],
         }),
      ).toContain("SCOPE ['s3://b/p/']");
   });

   it("escapes each scope literal", () => {
      expect(
         buildCloudStorageSecretSQL("s", {
            type: "s3",
            ...base,
            scope: ["s3://b/o'brien/", "s3://b/x/"],
         }),
      ).toContain("SCOPE ['s3://b/o''brien/', 's3://b/x/']");
   });

   it("emits no SCOPE when none is set, as the generic attach does", () => {
      for (const type of ["s3", "gcs"] as const) {
         expect(
            buildCloudStorageSecretSQL("s", { type, ...base }),
         ).not.toContain("SCOPE");
      }
   });
});

// The prefixes a DuckLake storage secret is held to. A configured data path wins;
// a catalog whose config states none (an orchestrator's, which leaves the path to
// the catalog so no attach can create one) is scoped to the path it recorded.
describe("storageSecretScope", () => {
   const main = { path: "main/", relative: true };
   const scopeOf = (
      input: Omit<Parameters<typeof storageSecretScope>[0], "catalog">,
   ) => storageSecretScope({ catalog: "lake", ...input });
   const schemas = (
      entries: Record<string, { path: string; relative: boolean }>,
   ) => new Map(Object.entries(entries));
   const view = (
      readable: string[],
      recorded: Record<string, { path: string; relative: boolean }>,
      root = "s3://bucket/org_a/db_b/",
   ) =>
      scopeOf({
         recordedDataPath: root,
         schemaPaths: schemas({ main, ...recorded }),
         readableSchemas: readable,
         readOnly: true,
         managed: true,
      });

   it("takes the configured data path with exactly one trailing slash", () => {
      for (const [url, scope] of [
         ["s3://bucket", "s3://bucket/"],
         ["s3://bucket/prefix", "s3://bucket/prefix/"],
         ["s3://bucket/prefix/", "s3://bucket/prefix/"],
         ["s3://bucket/prefix//", "s3://bucket/prefix/"],
      ]) {
         expect(
            scopeOf({
               configuredDataPath: url,
               readOnly: false,
               managed: false,
            }),
         ).toEqual([scope]);
      }
   });

   it("falls back to the data path the catalog recorded", () => {
      expect(
         scopeOf({
            recordedDataPath: "gs://bucket/org_a/db_b/",
            schemaPaths: schemas({ main }),
            readOnly: false,
            managed: false,
         }),
      ).toEqual(["gs://bucket/org_a/db_b/"]);
   });

   it("prefers a configured path over the recorded one", () => {
      expect(
         scopeOf({
            configuredDataPath: "s3://bucket/configured",
            recordedDataPath: "s3://bucket/recorded/",
            readOnly: false,
            managed: false,
         }),
      ).toEqual(["s3://bucket/configured/"]);
   });

   it("narrows a managed read-only attach to the main schema's path", () => {
      expect(
         scopeOf({
            recordedDataPath: "s3://bucket/org_a/db_b",
            schemaPaths: schemas({ main }),
            readOnly: true,
            managed: true,
         }),
      ).toEqual(["s3://bucket/org_a/db_b/main/"]);
      expect(view([], { main: { path: "/main", relative: true } })).toEqual([
         "s3://bucket/org_a/db_b/main/",
      ]);
      expect(
         view([], {
            main: { path: "s3://elsewhere/main", relative: false },
         }),
      ).toEqual(["s3://elsewhere/main/"]);
   });

   it("does not narrow a managed read-write attach, which writes other schemas", () => {
      expect(
         scopeOf({
            recordedDataPath: "s3://bucket/org_a/db_b/",
            schemaPaths: schemas({ main }),
            readableSchemas: ["extra_a"],
            readOnly: false,
            managed: true,
         }),
      ).toEqual(["s3://bucket/org_a/db_b/"]);
   });

   it("fails closed: no path, or a managed view without its main path, scopes to nothing", () => {
      expect(scopeOf({ readOnly: true, managed: false })).toBeUndefined();
      expect(
         scopeOf({
            recordedDataPath: "s3://bucket/org_a/db_b/",
            readOnly: true,
            managed: true,
         }),
      ).toBeUndefined();
      expect(
         scopeOf({
            recordedDataPath: "s3://bucket/org_a/db_b/",
            schemaPaths: schemas({
               extra_a: { path: "extra_a/", relative: true },
            }),
            readableSchemas: ["extra_a"],
            readOnly: true,
            managed: true,
         }),
      ).toBeUndefined();
   });

   it("reads an empty main path as the data path itself, as a catalog migrated from DuckLake 0.2 records it", () => {
      expect(
         view(
            [],
            { main: { path: "", relative: true } },
            "s3://bucket/org_a/db_b",
         ),
      ).toEqual(["s3://bucket/org_a/db_b/"]);
   });

   it("refuses a root that names no bucket, which DuckDB would match against every URL of the scheme", () => {
      for (const root of ["s3://", "s3:///", "gs://"]) {
         expect(
            scopeOf({
               configuredDataPath: root,
               readOnly: false,
               managed: false,
            }),
         ).toBeUndefined();
      }
      expect(
         view([], { main: { path: "gs://", relative: false } }),
      ).toBeUndefined();
   });

   it("leaves a local data path alone", () => {
      expect(
         scopeOf({
            configuredDataPath: "/srv/lake//",
            readOnly: false,
            managed: false,
         }),
      ).toEqual(["/srv/lake/"]);
   });

   describe("readable schemas of a managed read-only view", () => {
      let error: sinon.SinonStub;
      beforeEach(() => {
         error = sinon.stub(logger, "error");
      });
      afterEach(() => {
         error.restore();
      });

      it("returns main and each listed schema, with one trailing slash apiece", () => {
         expect(
            view(["extra_a", "extra_b"], {
               extra_a: { path: "extra_a/", relative: true },
               extra_b: {
                  path: "s3://bucket/org_a/db_b/extra_b//",
                  relative: false,
               },
            }),
         ).toEqual([
            "s3://bucket/org_a/db_b/main/",
            "s3://bucket/org_a/db_b/extra_a/",
            "s3://bucket/org_a/db_b/extra_b/",
         ]);
         expect(error.called).toBe(false);
      });

      it("drops, and logs with catalog and schema, an entry that does not resolve strictly under the data path", () => {
         const bad = {
            outside: { path: "s3://other/extra/", relative: false },
            sibling: {
               path: "s3://bucket/org_a/db_bx/extra/",
               relative: false,
            },
            parent: { path: "../x/", relative: true },
            inner_parent: { path: "a/../x/", relative: true },
            empty_segment: { path: "a//b/", relative: true },
            leading_slash: { path: "/extra/", relative: true },
            root_relative: { path: "", relative: true },
            root_slashes: { path: "//", relative: true },
            root_absolute: { path: "s3://bucket/org_a/db_b/", relative: false },
            root_absolute_bare: {
               path: "s3://bucket/org_a/db_b",
               relative: false,
            },
            bucketless: { path: "s3://", relative: false },
            dot: { path: "./x/", relative: true },
         };
         const names = Object.keys(bad);
         expect(view(names, bad)).toEqual(["s3://bucket/org_a/db_b/main/"]);
         expect(error.callCount).toBe(names.length);
         expect(error.getCalls().map((call) => call.args[1])).toEqual(
            names.map((schema) => ({ catalog: "lake", schema })),
         );
      });

      it("skips, and logs, a listed schema the catalog does not record", () => {
         expect(
            view(["extra_a", "ghost"], {
               extra_a: { path: "extra_a/", relative: true },
            }),
         ).toEqual([
            "s3://bucket/org_a/db_b/main/",
            "s3://bucket/org_a/db_b/extra_a/",
         ]);
         expect(error.callCount).toBe(1);
         expect(error.firstCall.args[1]).toEqual({
            catalog: "lake",
            schema: "ghost",
         });
      });

      it("keeps main's legacy handling whatever the listed schemas are", () => {
         expect(
            view(["extra_a"], {
               main: { path: "s3://elsewhere/main", relative: false },
               extra_a: { path: "extra_a/", relative: true },
            }),
         ).toEqual(["s3://elsewhere/main/", "s3://bucket/org_a/db_b/extra_a/"]);
      });

      it("lists a prefix once when two schemas share a path", () => {
         expect(
            view(["extra_a"], {
               extra_a: { path: "main/", relative: true },
            }),
         ).toEqual(["s3://bucket/org_a/db_b/main/"]);
      });

      it("refuses, naming both schemas, a listed schema whose scope reaches an unlisted schema's files", () => {
         expect(() =>
            view(["extra_a"], {
               extra_a: { path: "extra_a/", relative: true },
               nested: { path: "extra_a/nested/", relative: true },
            }),
         ).toThrow(/'extra_a'.*'nested'/);
         expect(() =>
            view(["extra_a"], {
               extra_a: { path: "extra_a/", relative: true },
               nested: {
                  path: "s3://bucket/org_a/db_b/extra_a/nested",
                  relative: false,
               },
            }),
         ).toThrow(/'extra_a'.*'nested'/);
      });

      it("refuses an unlisted schema under a main that is not the data root", () => {
         for (const main of [
            { path: "x/", relative: true },
            { path: "s3://bucket/org_a/db_b/x/", relative: false },
         ]) {
            expect(() =>
               view([], { main, other: { path: "x/y/", relative: true } }),
            ).toThrow(/'main'.*'other'/);
         }
      });

      it("keeps a catalog migrated from DuckLake 0.2 attachable: main's root-wide scope is warned about, not refused", () => {
         const warn = sinon.stub(logger, "warn");
         try {
            for (const main of [
               { path: "", relative: true },
               { path: "s3://bucket/org_a/db_b/", relative: false },
            ]) {
               warn.resetHistory();
               expect(
                  view([], { main, other: { path: "other/", relative: true } }),
               ).toEqual(["s3://bucket/org_a/db_b/"]);
               expect(warn.callCount).toBe(1);
               expect(String(warn.firstCall.args[0])).toContain("'lake'");
               expect(String(warn.firstCall.args[0])).toContain("'other'");
            }
            // A listed non-main schema is still refused, whatever main is.
            expect(() =>
               view(["extra_a"], {
                  main: { path: "", relative: true },
                  extra_a: { path: "extra_a/", relative: true },
                  nested: { path: "extra_a/nested/", relative: true },
               }),
            ).toThrow(/'extra_a'.*'nested'/);
         } finally {
            warn.restore();
         }
      });

      it("lets an unlisted schema stand beside the listed ones, even by a shared name prefix", () => {
         expect(
            view(["extra_a"], {
               extra_a: { path: "extra_a/", relative: true },
               extra_ab: { path: "extra_ab/", relative: true },
               elsewhere: { path: "s3://other/x/", relative: false },
            }),
         ).toEqual([
            "s3://bucket/org_a/db_b/main/",
            "s3://bucket/org_a/db_b/extra_a/",
         ]);
      });
   });
});

describe("attached database ATTACH and SECRET SQL quotes the name", () => {
   // Built as if validation had been bypassed: each statement must still read
   // as exactly one statement to DuckDB's parser, with the name inside a quoted
   // identifier or an escaped string literal.
   const hostileNames = [
      'evil"; SELECT 1 --',
      "evil'; SELECT 1 --",
      "evil AS x; DROP TABLE t; --",
      "evil\nSELECT 1",
   ];

   it("finds the CA bundle the bigquery extension would: an absolute SSL_CERT_FILE, then its system bundles in order", () => {
      const readable = (files: string[]) => (file: string) =>
         files.includes(file);
      expect(
         bigQueryCaBundlePath(
            "/opt/ca.pem",
            readable(["/opt/ca.pem", "/etc/ssl/certs/ca-certificates.crt"]),
         ),
      ).toBe("/opt/ca.pem");
      expect(
         bigQueryCaBundlePath(
            // Not undefined, which reads the host's own SSL_CERT_FILE.
            "",
            readable(["/etc/ssl/cert.pem", "/etc/pki/tls/certs/ca-bundle.crt"]),
         ),
      ).toBe("/etc/pki/tls/certs/ca-bundle.crt");
      // An SSL_CERT_FILE that is missing, or relative, is passed over.
      expect(
         bigQueryCaBundlePath(
            "/missing.pem",
            readable(["/etc/ssl/certs/ca-certificates.crt"]),
         ),
      ).toBe("/etc/ssl/certs/ca-certificates.crt");
      expect(
         bigQueryCaBundlePath(
            "relative/ca.pem",
            readable(["relative/ca.pem", "/etc/ssl/cert.pem"]),
         ),
      ).toBe("/etc/ssl/cert.pem");
      expect(bigQueryCaBundlePath(undefined, () => false)).toBeUndefined();
   });

   it("keeps a valid name's BigQuery ATTACH as it was, but quoted", () => {
      expect(
         bigQueryAttachSQL(
            "sales_bq",
            "my-project",
            "secret_bigquery_sales_bq",
         ),
      ).toBe(
         `ATTACH 'project=my-project' AS "sales_bq" (TYPE bigquery, READ_ONLY, ` +
            `SECRET secret_bigquery_sales_bq);`,
      );
   });

   // Under the lockdown's enable_external_access=false, the extension
   // answers only through an attachment made before the lock that bound its
   // credentials at ATTACH (hafenkran/duckdb-bigquery#244): the named SECRET.
   it("attaches BigQuery naming its secret, so the attachment keeps it under the lockdown", () => {
      const sql = bigQueryAttachSQL("sales_bq", "my-project", "secret_x");
      expect(sql).toContain("SECRET secret_x");
      expect(sql).toContain("READ_ONLY");
      // A build's federation runs bigquery_execute, refused on a read-only one.
      expect(
         bigQueryAttachSQL("sales_bq", "my-project", "secret_x", {
            readOnly: false,
         }),
      ).not.toContain("READ_ONLY");
      expect(() =>
         bigQueryAttachSQL("sales_bq", "my-project", "secret x; DROP"),
      ).toThrow("Not a BigQuery secret name");
   });

   it("keeps a valid name's Snowflake statements as they were, but quoted", () => {
      const statements = snowflakeAttachSQL("sales_sf", [
         "      TYPE snowflake",
      ]);
      expect(statements.createSecret).toBe(
         `CREATE OR REPLACE SECRET "sales_sf_secret" (\n      TYPE snowflake\n   );`,
      );
      expect(statements.test).toBe(
         `SELECT * FROM snowflake_query('SELECT 1', 'sales_sf_secret');`,
      );
      expect(statements.attach).toBe(
         `ATTACH 'sales_sf' AS "sales_sf" (TYPE snowflake, SECRET "sales_sf_secret", READ_ONLY);`,
      );
   });

   for (const name of hostileNames) {
      it(`quotes and escapes a hostile name (${JSON.stringify(name)})`, async () => {
         const bigquery = bigQueryAttachSQL(name, "p'roj", "secret_x");
         expect(bigquery).toContain(`AS "${name.replace(/"/g, '""')}"`);
         expect(bigquery).toContain(`'project=p''roj'`);
         expect(await countStatements(bigquery)).toBe(1);

         const snowflake = snowflakeAttachSQL(name, ["      TYPE snowflake"]);
         const quotedSecret = `"${`${name}_secret`.replace(/"/g, '""')}"`;
         expect(snowflake.createSecret).toContain(
            `CREATE OR REPLACE SECRET ${quotedSecret} (`,
         );
         expect(snowflake.test).toContain(
            `'${`${name}_secret`.replace(/'/g, "''")}'`,
         );
         expect(snowflake.attach).toContain(
            `ATTACH '${name.replace(/'/g, "''")}' AS "${name.replace(/"/g, '""')}"`,
         );
         expect(snowflake.attach).toContain(`SECRET ${quotedSecret},`);
         for (const sql of [
            snowflake.createSecret,
            snowflake.test,
            snowflake.attach,
         ]) {
            expect(await countStatements(sql)).toBe(1);
         }
      });
   }

   it("leaves a valid name's catalog reachable by its unquoted name", async () => {
      // A model reads an attached catalog as `name.schema.table`, unquoted:
      // quoting the alias at ATTACH must not change the name it answers to.
      const connection = new DuckDBConnection({
         name: "attach_quote_probe",
         databasePath: ":memory:",
      });
      try {
         const alias = bigQueryAttachSQL("Sales_Db", "x", "secret_x").match(
            / AS ("[^"]+") /,
         )?.[1];
         expect(alias).toBe(`"Sales_Db"`);
         await connection.runSQL(`ATTACH ':memory:' AS ${alias}`);
         await connection.runSQL(
            "CREATE TABLE Sales_Db.main.t AS SELECT 1 AS a",
         );
         const result = await connection.runSQL("SELECT a FROM sales_db.t");
         expect(result.rows).toEqual([{ a: 1 }]);
      } finally {
         await connection.close();
      }
   });
});

describe("buildCloudStorageSecretSQL — region", () => {
   // Built as if validation had been bypassed: a quote in the region must stay
   // inside its string literal, on both S3 arms.
   const hostile = "us-east-1'); SET threads=1; --";

   for (const provider of ["config", "credential_chain"] as const) {
      it(`escapes the region on the ${provider} arm`, async () => {
         const sql = buildCloudStorageSecretSQL("secret_s3_x", {
            type: "s3",
            accessKeyId: "AK",
            secretAccessKey: "SK",
            region: hostile,
            provider,
         });
         expect(sql).toContain(`REGION '${hostile.replace(/'/g, "''")}'`);
         expect(await countStatements(sql)).toBe(1);
      });
   }

   it("keeps a valid region as it was", () => {
      expect(
         buildCloudStorageSecretSQL("secret_s3_x", {
            type: "s3",
            accessKeyId: "AK",
            secretAccessKey: "SK",
            region: "eu-west-2",
         }),
      ).toContain("REGION 'eu-west-2'");
   });
});

describe("a Postgres connection looked up with no name", () => {
   it("is the brokered connection a named lookup gets, never the registry's unpooled one", async () => {
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "pg_default",
               type: "postgres",
               postgresConnection: { host: "db.example", databaseName: "d" },
            },
         ],
         "/tmp",
      );
      try {
         const unnamed =
            await config.malloyConfig.connections.lookupConnection();
         const named =
            await config.malloyConfig.connections.lookupConnection(
               "pg_default",
            );
         expect(unnamed).toBeInstanceOf(EnvironmentPooledPostgresConnection);
         expect(unnamed).toBe(named);
      } finally {
         await config.releaseConnections();
      }
   });
});

describe("a connection test", () => {
   it("opens its own fresh login, and leaves the live connection's pools as they were", async () => {
      // Accepts the socket and never answers: the test's login waits on it.
      const sockets: import("net").Socket[] = [];
      const silent = (await import("net")).createServer((socket) => {
         sockets.push(socket);
      });
      await new Promise<void>((r) => silent.listen(0, "127.0.0.1", r));
      const port = (silent.address() as import("net").AddressInfo).port;
      const pg = { host: "127.0.0.1", port, databaseName: "d", userName: "u" };
      const live = buildEnvironmentMalloyConfig(
         [{ name: "pg_live", type: "postgres", postgresConnection: pg }],
         "/tmp",
      );
      try {
         const connection =
            (await live.malloyConfig.connections.lookupConnection(
               "pg_live",
            )) as unknown as PooledPostgresConnection;
         await connection.getPool();
         const capNow = () =>
            sessionTotals().find((d) =>
               d.connections.some((c) => c.connection === "pg_live"),
            )?.cap;
         const before = capNow();
         const testing = testConnectionConfig({
            name: "pg_probe",
            type: "postgres",
            postgresConnection: pg,
            sessionLimit: 1,
         });
         // Wait until the probe's login reached the database.
         const until = Date.now() + 5_000;
         while (sockets.length === 0 && Date.now() < until) {
            await new Promise((r) => setTimeout(r, 20));
         }
         expect(sockets.length).toBeGreaterThan(0);
         // The probe logs in on its own, and the live connection's pools are
         // what they were.
         expect(capNow()).toBe(before);
         for (const socket of sockets) socket.destroy();
         expect((await testing).status).toBe("failed");
      } finally {
         for (const socket of sockets) socket.destroy();
         silent.close();
         await live.releaseConnections();
      }
   });
});

describe("a closed Postgres connection", () => {
   it("refuses a later statement rather than opening a member with its retired configuration", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_closed",
         host: "127.0.0.1",
         port: 1,
         databaseName: "d",
         username: "u",
      });
      await connection.getPool();
      await connection.close();
      const members = () =>
         sessionTotals().filter((d) =>
            d.connections.some((c) => c.connection === "pg_closed"),
         ).length;
      expect(members()).toBe(0);
      await expect(connection.getPool()).rejects.toThrow(
         "Connection 'pg_closed' was closed",
      );
      expect(members()).toBe(0);
   });
});

describe("a connection's own pool sizes (phase 4)", () => {
   it("size its own pools and its catalog connection's, the settings' defaults applying where it sets none", async () => {
      const pg = { host: "127.0.0.1", port: 1, databaseName: "sized_db" };
      const mssql = {
         server: "sized.example.com",
         database: "d",
         user: "u",
         password: "p",
      };
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "pg_sized",
               type: "postgres",
               postgresConnection: pg,
               queryPoolSize: 7,
               buildPoolSize: 3,
            },
            { name: "pg_default", type: "postgres", postgresConnection: pg },
            {
               name: "mssql_sized",
               type: "sqlserver",
               sqlserverConnection: mssql,
               queryPoolSize: 6,
            } as never,
         ],
         "/tmp",
         false,
         { environmentName: "env_sized" },
      );
      try {
         // Registration is lazy only as far as the client config is read.
         await new Promise((r) => setTimeout(r, 20));
         const entry = (name: string) =>
            sessionBroker()
               .connectionStatus()
               .find((c) => c.connection === name)?.sessions;
         expect(entry("pg_sized")).toMatchObject({
            query: { size: 7 },
            build: { size: 3 },
            catalog: { query: { size: 7 } },
         });
         expect(entry("pg_default")).toMatchObject({
            query: { size: 4 },
            build: { size: 2 },
            catalog: { query: { size: 4 } },
         });
         expect(entry("mssql_sized")).toMatchObject({
            query: { size: 6 },
            build: { size: 2 },
            catalog: { query: { size: 6 } },
         });
      } finally {
         await config.releaseConnections();
      }
   });
});

describe("a configured Postgres connection before its first use", () => {
   it("lists each connection in /status, its retired sessionLimit sizing nothing, with no session opened (j)", async () => {
      const pg = { host: "127.0.0.1", port: 1, databaseName: "declared_db" };
      const config = buildEnvironmentMalloyConfig(
         [
            { name: "pg_a", type: "postgres", postgresConnection: pg },
            {
               name: "pg_b",
               type: "postgres",
               postgresConnection: pg,
               sessionLimit: 2,
            },
         ],
         "/tmp",
         false,
         { environmentName: "env_declared" },
      );
      try {
         // Registration is lazy only as far as the client config is read.
         await new Promise((r) => setTimeout(r, 20));
         const entry = (name: string) =>
            sessionBroker()
               .connectionStatus()
               .find((c) => c.connection === name);
         // One entry each, nothing shared per database; pg_b's sessionLimit
         // of 2 sizes nothing: the default pools, 4 and 2.
         for (const name of ["pg_a", "pg_b"]) {
            expect(entry(name)).toMatchObject({
               environment: "env_declared",
               connection: name,
               sessions: {
                  query: { size: 4, open: 0 },
                  build: { size: 2 },
               },
            });
         }
      } finally {
         await config.releaseConnections();
      }
      expect(
         sessionTotals().some((d) =>
            d.connections.some((c) => c.connection === "pg_a"),
         ),
      ).toBe(false);
   });
});

describe("buildCloudStorageSecretSQL for a DuckLake catalog's Azure storage", () => {
   const azureSQL = (azureStorageConnection: Record<string, unknown>) =>
      buildCloudStorageSecretSQL("azure_storage_lake", {
         ...resolveCloudStorageCredentials({
            name: "lake",
            type: "azure_storage",
            azureStorageConnection: azureStorageConnection as never,
         }),
         scope: ["abfss://ducklake@acct.dfs.core.windows.net/org_a/"],
      });

   it("signs as the host's identity through the chain it names, scoped, with no key", () => {
      const sql = azureSQL({
         provider: "credential_chain",
         accountName: "acct",
         chain: "workload_identity",
      });
      expect(sql).toContain("TYPE azure");
      expect(sql).toContain("PROVIDER credential_chain");
      expect(sql).toContain("CHAIN 'workload_identity'");
      expect(sql).toContain("ACCOUNT_NAME 'acct'");
      expect(sql).toContain(
         "SCOPE ['abfss://ducklake@acct.dfs.core.windows.net/org_a/']",
      );
      expect(sql).not.toMatch(/CONNECTION_STRING|ACCOUNT_KEY|CLIENT_SECRET/);
   });

   it("names Publisher's default chain when the connection names none", () => {
      expect(
         azureSQL({ provider: "credential_chain", accountName: "acct" }),
      ).toContain(`CHAIN '${DEFAULT_AZURE_CREDENTIAL_CHAIN}'`);
   });

   it("signs as a service principal, its values escaped", () => {
      const sql = azureSQL({
         provider: "service_principal",
         accountName: "acct",
         tenantId: "tenant",
         clientId: "client",
         clientSecret: "it's",
      });
      expect(sql).toContain("PROVIDER service_principal");
      expect(sql).toContain("TENANT_ID 'tenant'");
      expect(sql).toContain("CLIENT_ID 'client'");
      expect(sql).toContain("CLIENT_SECRET 'it''s'");
      expect(sql).not.toContain("CHAIN");
   });
});
