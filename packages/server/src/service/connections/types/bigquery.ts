// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The `bigquery` connection type's registry entry: Malloy's dialect for it is `standardsql`. */

import { boolean, Mismatch } from "../../../settings/types";
import { externalEnv } from "../../../settings";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../../api";
import { logger } from "../../../logger";
import {
   allowFileForLockdown,
   runInternalSQL,
} from "../../duckdb/duckdb_lockdown";
import {
   escapeSQL,
   installAndLoadExtension,
   sanitizeSecretName,
} from "../../duckdb/duckdb_session_setup";
import { duckdbLiteral, quoteIdentifier } from "../../core/quoting";
import { federatedSourceAlias } from "./postgres";
import { BigQuery } from "@google-cloud/bigquery";
import * as fs from "fs";
import * as path from "path";
import type { Connection, TableSourceDef } from "@malloydata/malloy";
import { getImpersonatedAuthClient } from "../gcp_impersonation";
import { assertGoogleCredentialsIsNotADirectory } from "../google_credentials";
import {
   columnsOfSchema,
   extractErrorDataFromError,
   type SchemaField,
   withIntrospectionFailure,
} from "../introspection_helpers";
import {
   attributesOf,
   type ApiConnection,
   type ApiSchema,
   type ApiTable,
   type AttachedDatabase,
   type ConnectionDialect,
   type CoreConnectionEntry,
   type FederatedHandle,
   type FederationConfig,
   type NamedConnection,
} from "./types";

export const BIGQUERY: ConnectionDialect<"bigquery"> = Object.freeze({
   type: "bigquery",
   attributes: attributesOf("bigquery", {
      isPool: false,
      canStream: true,
   }),
   validateShape: validateBigQueryShape,
   coreEntry: buildBigQueryEntry,
   introspector: Object.freeze({
      schemas: getSchemasForBigQuery,
      tables: listTablesForBigQuery,
   }),
   attached: Object.freeze({
      attach: attachBigQuery,
      test: testAttachedBigQuery,
      secretName: bigQueryDetachSecret,
   }),
   passthrough: Object.freeze({
      federate: federateBigQuery,
      wrap: wrapBigQuery,
   }),
});

// Field names follow Google's service-account key file format, so they are
// fixed by that format and do not track Publisher's own vocabulary.
type ServiceAccountKey = {
   type?: string;
   project_id?: string;
   private_key?: string;
   client_email?: string;
   [key: string]: unknown;
};

function parseServiceAccountKey(json?: string): ServiceAccountKey | undefined {
   if (!json) return undefined;
   const keyData = JSON.parse(json) as ServiceAccountKey;
   const requiredFields = ["type", "project_id", "private_key", "client_email"];
   for (const field of requiredFields) {
      if (!keyData[field]) {
         throw new Error(
            `Invalid service account key: missing "${field}" field`,
         );
      }
   }
   if (keyData.type !== "service_account") {
      throw new Error('Invalid service account key: incorrect "type" field');
   }
   return keyData;
}

function validateBigQueryShape(connection: ApiConnection): void {
   const bigquery = connection.bigqueryConnection;
   if (bigquery?.impersonateServiceAccount) {
      // An authClient replaces the credential entirely, so a key alongside it
      // would look live while the impersonated identity runs every query.
      // Core refuses this too; refusing here makes it a load-time error.
      if (bigquery.serviceAccountKeyJson) {
         throw new Error(
            `Connection '${connection.name}' sets impersonateServiceAccount ` +
               `and serviceAccountKeyJson. Impersonation replaces the ` +
               `credential entirely — the key would be ignored — so supply ` +
               `one or the other.`,
         );
      }
      // With an authClient the SDK resolves the project through the
      // impersonated credential, not ADC, so auto-detection is no fallback.
      if (!bigquery.billingProjectId) {
         throw new Error(
            `Connection '${connection.name}' sets impersonateServiceAccount ` +
               `but no billingProjectId. Impersonated connections resolve ` +
               `the project through the impersonated credential, so the ` +
               `project that runs (and is billed for) jobs must be named ` +
               `explicitly.`,
         );
      }
   }
}

/**
 * The credential and project a BigQuery connection runs as. Query execution
 * ({@link buildBigQueryEntry}, which hands them to Malloy's connection) and
 * schema discovery ({@link createBigQueryClient}) both read them here, so a
 * connection that answers queries also lists its schemas (#1164).
 *
 * - `impersonateServiceAccount` set: every call runs as that service account.
 *   It never falls back to ambient credentials: a failure to mint its token
 *   fails the call.
 * - `serviceAccountKey` set: the key.
 * - neither: Application Default Credentials, found the way the Google SDK
 *   finds them (GOOGLE_APPLICATION_CREDENTIALS, gcloud's file, the metadata
 *   server), whatever other settings (project, location, billing) the
 *   connection carries.
 *
 * `projectId` is the project unqualified tables resolve against:
 * `defaultProjectId`, else the key's. Unset, Malloy's connection takes the
 * billing project, else the one the credential names.
 */
export interface BigQueryCredentials {
   impersonateServiceAccount?: string;
   serviceAccountKey?: ServiceAccountKey;
   projectId?: string;
   billingProjectId?: string;
}

export function bigQueryCredentials(
   connection: ApiConnection,
): BigQueryCredentials {
   const bigquery = connection.bigqueryConnection;
   const serviceAccountKey = parseServiceAccountKey(
      bigquery?.serviceAccountKeyJson as string | undefined,
   );
   return {
      impersonateServiceAccount: bigquery?.impersonateServiceAccount,
      serviceAccountKey,
      projectId: bigquery?.defaultProjectId || serviceAccountKey?.project_id,
      billingProjectId: bigquery?.billingProjectId,
   };
}

function buildBigQueryEntry(connection: NamedConnection): CoreConnectionEntry {
   const { serviceAccountKey, impersonateServiceAccount, projectId } =
      bigQueryCredentials(connection);
   // Impersonation rides the config-overlay mechanism: the pojo carries a
   // plain-JSON reference, which the `gcpImpersonation` overlay registered by
   // buildEnvironmentMalloyConfig resolves to a live auth client. The property
   // is opaque, overlay-sourced and mustHaveValue, so a literal can never
   // satisfy it and an unresolved reference errors instead of falling back to
   // ambient ADC. The reference embeds the SA email, so core's connection
   // digest (and so the BuildID) is per identity.
   return {
      is: "bigquery",
      projectId,
      serviceAccountKey,
      // Spread rather than `authClient: x ?? undefined`: the property is
      // mustHaveValue and core checks whether it is SET, so an undefined
      // entry would fail every plain connection with "no value arrived".
      ...(impersonateServiceAccount
         ? {
              authClient: {
                 gcpImpersonation: impersonateServiceAccount,
              },
           }
         : {}),
      location: connection.bigqueryConnection?.location,
      maximumBytesBilled: connection.bigqueryConnection?.maximumBytesBilled,
      timeoutMs: connection.bigqueryConnection?.queryTimeoutMilliseconds,
      billingProjectId: connection.bigqueryConnection?.billingProjectId,
      dbmeta: configBoolean(
         connection.bigqueryConnection?.dbmeta,
         `dbmeta on BigQuery connection "${connection.name}"`,
      ),
   };
}

const BOOLEAN = boolean();

/**
 * A boolean connection setting as a boolean. A string, as `${VAR}`
 * substitution and API clients deliver it, is read the way a boolean setting
 * is, blank as unset; anything else is refused rather than dropped.
 */
export function configBoolean(
   value: unknown,
   name: string,
): boolean | undefined {
   if (value === undefined || value === null) return undefined;
   if (typeof value === "boolean") return value;
   if (typeof value === "string") {
      if (value.trim() === "") return undefined;
      try {
         return BOOLEAN.fromString(value);
      } catch (error) {
         if (!(error instanceof Mismatch)) throw error;
      }
   }
   throw new Error(
      `Invalid value for ${name}: expected ${BOOLEAN.expected}, got ${JSON.stringify(value)}`,
   );
}

interface BigQueryServiceAccount {
   projectId: string;
   serviceAccountJson: string;
   clientEmail: string;
}

/**
 * Validate a BigQuery connection's service account key and resolve its
 * project. The DuckDB BIGQUERY secret authenticates only with a key, so the
 * read-only attach and the build-time federation both require one.
 */
function parseBigQueryServiceAccount(
   name: string | undefined,
   config: components["schemas"]["BigqueryConnection"],
): BigQueryServiceAccount {
   const keyData = parseServiceAccountKey(config.serviceAccountKeyJson);
   if (keyData) {
      return {
         projectId: (keyData.project_id || config.defaultProjectId) as string,
         serviceAccountJson: config.serviceAccountKeyJson as string,
         clientEmail: keyData.client_email as string,
      };
   }
   throw new Error(
      `BigQuery project_id and service account key required for: ${name}`,
   );
}

/**
 * The system CA bundles the bigquery extension looks for, in its order, when
 * `SSL_CERT_FILE` names none.
 */
const SYSTEM_CA_BUNDLES = [
   "/etc/ssl/certs/ca-certificates.crt",
   "/etc/pki/tls/certs/ca-bundle.crt",
   "/etc/ssl/ca-bundle.pem",
   "/etc/ssl/cert.pem",
   "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
   "/etc/openssl/certs/ca-certificates.crt",
   "/var/lib/ca-certificates/ca-bundle.pem",
   "/usr/local/share/certs/ca-root-nss.crt",
   "/usr/local/etc/openssl/cert.pem",
];

/** Whether `file` is a regular file this process can read. */
function isReadableFile(file: string): boolean {
   try {
      if (!fs.statSync(file).isFile()) return false;
      fs.accessSync(file, fs.constants.R_OK);
      return true;
   } catch {
      return false;
   }
}

/**
 * The host's CA bundle, found as the bigquery extension finds one: an
 * absolute `SSL_CERT_FILE`, then the system bundles it knows of; undefined
 * when none is a readable file.
 */
export function bigQueryCaBundlePath(
   sslCertFile: string | undefined = externalEnv("SSL_CERT_FILE"),
   readable: (file: string) => boolean = isReadableFile,
): string | undefined {
   return [sslCertFile, ...SYSTEM_CA_BUNDLES].find(
      (file): file is string =>
         !!file && path.isAbsolute(file) && readable(file),
   );
}

/**
 * Point the bigquery extension at the host's CA bundle before an ATTACH, and
 * allow that one file through the lockdown that follows. An attachment keeps
 * the HTTP settings it was made with, and under the lockdown the extension
 * neither looks for a CA bundle itself (it does that only while external
 * access is on) nor opens one DuckDB's file policy refuses. With none set,
 * its HTTP client looks where it was built to look, no file on a Debian or
 * Ubuntu host, and every call through the attachment fails with "Problem with
 * the SSL CA cert". A host where no bundle is found is left as it is.
 */
async function pinBigQueryCaBundle(
   connection: DuckDBConnection,
): Promise<void> {
   const bundle = bigQueryCaBundlePath();
   if (bundle === undefined) {
      logger.warn(
         'No CA bundle found for the bigquery extension: its calls under the lockdown will fail with "Problem with the SSL CA cert". Set SSL_CERT_FILE to the host\'s CA bundle.',
      );
      return;
   }
   await connection.runSQL(
      `SET bq_curl_ca_bundle_path = ${duckdbLiteral(bundle)}`,
   );
   allowFileForLockdown(connection, bundle);
}

/** Load the bigquery extension and create the secret scoped to the project. */
async function createBigQuerySecret(
   connection: DuckDBConnection,
   name: string | undefined,
   { projectId, serviceAccountJson }: BigQueryServiceAccount,
): Promise<string> {
   await installAndLoadExtension(connection, "bigquery", true);

   const secretName = sanitizeSecretName(`bigquery_${name}`);
   const escapedJson = escapeSQL(serviceAccountJson);
   await connection.runSQL(`
      CREATE OR REPLACE SECRET ${secretName} (
         TYPE BIGQUERY,
         SCOPE '${escapeSQL(`bq://${projectId}`)}',
         SERVICE_ACCOUNT_JSON '${escapedJson}'
      );
   `);
   return secretName;
}

/**
 * The ATTACH of a BigQuery project under `name`, authenticated by
 * `secretName`. The alias is quoted as a DuckDB identifier and the project as
 * a string literal, so neither can end the statement, whatever validation the
 * name passed.
 *
 * Made before the lockdown sets `enable_external_access` false, it keeps
 * working after: the extension (v0.15.0 on, hafenkran/duckdb-bigquery#244)
 * answers `bigquery_query`, `bigquery_execute`, `bigquery_jobs` and
 * `bigquery_scan` through an attachment that bound its credentials at ATTACH,
 * as Postgres and MySQL keep theirs. A new ATTACH, or a call that names a
 * project rather than an attachment, is refused once external access is off.
 * The credentials bound are the named SECRET's: a service account key, which
 * the extension keeps (Application Default Credentials would not be).
 *
 * `readOnly: false` only for a build session's federation, whose labelled
 * read runs `bigquery_execute`, which the extension refuses on a read-only
 * attachment.
 */
export function bigQueryAttachSQL(
   name: string,
   projectId: string,
   secretName: string,
   { readOnly = true }: { readOnly?: boolean } = {},
): string {
   // Named as CREATE SECRET named it (sanitizeSecretName), unquoted, so the
   // lookup resolves the same secret; the shape check keeps it a bare word.
   if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(secretName)) {
      throw new Error(`Not a BigQuery secret name: ${secretName}`);
   }
   const mode = readOnly ? ", READ_ONLY" : "";
   return (
      `ATTACH '${escapeSQL(`project=${projectId}`)}' AS ${quoteIdentifier(name, "duckdb")} ` +
      `(TYPE bigquery${mode}, SECRET ${secretName});`
   );
}

async function attachBigQuery(
   connection: DuckDBConnection,
   attachedDb: AttachedDatabase,
): Promise<void> {
   if (!attachedDb.bigqueryConnection) {
      throw new Error(
         `BigQuery connection configuration missing for: ${attachedDb.name}`,
      );
   }

   const key = parseBigQueryServiceAccount(
      attachedDb.name,
      attachedDb.bigqueryConnection,
   );
   logger.info(`Using service account: ${key.clientEmail}`);
   const { projectId } = key;
   const secretName = await createBigQuerySecret(
      connection,
      attachedDb.name,
      key,
   );
   logger.info(
      `Created BigQuery secret: ${secretName} for project: ${projectId}`,
   );

   await pinBigQueryCaBundle(connection);
   await connection.runSQL(
      bigQueryAttachSQL(attachedDb.name ?? "", projectId, secretName),
   );
   logger.info(`Successfully attached BigQuery database: ${attachedDb.name}`);
}

/** The probe a connection test runs on an attached BigQuery database. */
async function testAttachedBigQuery(
   duckdbConnection: DuckDBConnection,
   name: string,
): Promise<void> {
   await runInternalSQL(
      duckdbConnection,
      `SELECT database_name FROM duckdb_databases() WHERE database_name = '${escapeSQL(name)}'`,
   );
   logger.info(`Attached BigQuery database test passed: ${name}`);
}

/** The secret a BigQuery attachment creates, as its detach drops it. */
function bigQueryDetachSecret(name: string): string {
   return sanitizeSecretName(`bigquery_${name}`);
}

async function federateBigQuery(
   connection: DuckDBConnection,
   config: FederationConfig,
): Promise<FederatedHandle> {
   const bq = config.bigqueryConnection;
   if (!bq) {
      throw new Error(
         `BigQuery connection configuration missing for: ${config.name}`,
      );
   }

   // A build federating from a BigQuery source connection may carry
   // impersonation legitimately (for the serve path). The DuckDB BIGQUERY secret
   // takes a key, not a token, so name that limitation rather than fall through
   // to the generic "service account key required".
   if (bq.impersonateServiceAccount) {
      throw new Error(
         `BigQuery connection '${config.name}' uses impersonateServiceAccount, ` +
            `which cannot federate through DuckDB: the DuckDB BIGQUERY secret ` +
            `authenticates with a service account key, not a token. Federated ` +
            `builds from this source require serviceAccountKeyJson.`,
      );
   }
   const key = parseBigQueryServiceAccount(config.name, bq);
   const { projectId } = key;
   const secretName = await createBigQuerySecret(connection, config.name, key);
   // The source attached under an alias of its own, before the lockdown
   // that follows (bigQueryAttachSQL): a call by bare project id is refused
   // once external access is off, a call through this attachment is not.
   // Read-write, because the labelled read runs bigquery_execute.
   const alias = federatedSourceAlias();
   await pinBigQueryCaBundle(connection);
   await connection.runSQL(
      bigQueryAttachSQL(alias, projectId, secretName, { readOnly: false }),
   );
   logger.info(
      `Federated BigQuery source for passthrough: project ${projectId}`,
   );
   return { handle: alias, sourceType: "bigquery", privateAlias: alias };
}

/** A SELECT as a bigquery_query call: the attachment, then the SQL. */
function wrapBigQuery(handle: string, innerSQL: string): string {
   const sql = `'${escapeSQL(innerSQL)}'`;
   const h = `'${escapeSQL(handle)}'`;
   // bigquery_query(<attached db>, <sql>): the attachment's own credentials.
   return `SELECT * FROM bigquery_query(${h}, ${sql})`;
}

/**
 * The client schema discovery lists datasets and tables with. It
 * authenticates exactly as the connection's queries do
 * ({@link bigQueryCredentials}), and lists the project its queries resolve
 * unqualified tables against: the connection's project, else the billing
 * project, else the one the credential names.
 */
export async function createBigQueryClient(
   connection: ApiConnection,
): Promise<BigQuery> {
   // The load-time checks the query path ran: a key beside impersonation,
   // or impersonation with no billing project, never reaches a client.
   validateBigQueryShape(connection);
   const credentials = bigQueryCredentials(connection);
   const projectId =
      credentials.projectId || credentials.billingProjectId || undefined;

   if (credentials.impersonateServiceAccount) {
      // Discovery runs as the same identity as the queries: falling through
      // to ambient ADC would read schemas as the publisher's own broad
      // credential, the identity impersonation exists to avoid.
      return new BigQuery({
         projectId,
         authClient: await getImpersonatedAuthClient(
            credentials.impersonateServiceAccount,
         ),
      });
   }
   if (credentials.serviceAccountKey) {
      return new BigQuery({
         projectId,
         credentials: credentials.serviceAccountKey,
      });
   }
   // Ambient credentials. google-auth reports a directory as a file that does
   // not exist, so name that case first, as the connection test does.
   assertGoogleCredentialsIsNotADirectory();
   return new BigQuery({ projectId });
}

async function getSchemasForBigQuery(
   connection: ApiConnection,
): Promise<ApiSchema[]> {
   return withIntrospectionFailure(
      `schemas for BigQuery connection ${connection.name}`,
      async () => {
         const bigquery = await createBigQueryClient(connection);
         const [datasets] = await bigquery.getDatasets();

         return await Promise.all(
            datasets.map(async (dataset) => {
               const [metadata] = await dataset.getMetadata();
               return {
                  name: dataset.id,
                  isHidden: false,
                  isDefault: false,
                  description: (metadata as { description?: string })
                     ?.description,
               };
            }),
         );
      },
   );
}

/**
 * BigQuery: list tables via API client, then fetch each table's schema
 * individually since BigQuery's INFORMATION_SCHEMA is region-scoped.
 */
async function listTablesForBigQuery(
   connection: ApiConnection,
   schemaName: string,
   malloyConnection: Connection,
   tableNames?: string[],
): Promise<ApiTable[]> {
   return withIntrospectionFailure(
      `tables for BigQuery schema ${schemaName} in connection ${connection.name}`,
      async () => {
         const bigquery = await createBigQueryClient(connection);
         // bigquery.dataset() takes a BARE dataset id, so a project-qualified
         // schema ("project.dataset") must be split, or it resolves to a missing
         // dataset in the default project and the orphan sweep cannot see its
         // tables. Split on the LAST dot so "domain.com:project" ids survive.
         const lastDot = schemaName.lastIndexOf(".");
         const dataset =
            lastDot === -1
               ? bigquery.dataset(schemaName)
               : bigquery.dataset(schemaName.slice(lastDot + 1), {
                    projectId: schemaName.slice(0, lastDot),
                 });
         const [tables] = await dataset.getTables();

         let names = tables
            .map((table) => table.id)
            .filter((id): id is string => id !== undefined);
         if (tableNames) {
            const allowed = new Set(tableNames);
            names = names.filter((id) => allowed.has(id));
         }

         const results = await Promise.all(
            names.map(async (tableName) => {
               const tablePath = `${schemaName}.${tableName}`;
               try {
                  const source = await (
                     malloyConnection as Connection & {
                        fetchTableSchema: (
                           tableKey: string,
                           tablePath: string,
                        ) => Promise<TableSourceDef | undefined>;
                     }
                  ).fetchTableSchema(tableName, tablePath);
                  const columns = columnsOfSchema(
                     source?.fields as SchemaField[] | undefined,
                  );
                  return { resource: tablePath, columns };
               } catch (error) {
                  logger.warn(`Failed to get schema for table ${tableName}`, {
                     error: extractErrorDataFromError(error),
                     schemaName,
                     tableName,
                  });
                  return { resource: tablePath, columns: [] };
               }
            }),
         );
         return results;
      },
   );
}
