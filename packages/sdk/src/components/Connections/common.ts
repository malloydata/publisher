// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { HTMLInputTypeAttribute } from "react";
import { ConnectionTypeEnum } from "../../client/api";
import type {
   AzureConnection,
   BigqueryConnection,
   DatabricksConnection,
   DucklakeConnection,
   GCSConnection,
   MotherDuckConnection,
   MysqlConnection,
   PostgresConnection,
   S3Connection,
   SnowflakeConnection,
   SqlserverConnection,
   TrinoConnection,
} from "../../client/api";

type ConnectionField = {
   label: string;
   name: keyof (PostgresConnection &
      BigqueryConnection &
      SnowflakeConnection &
      TrinoConnection &
      DatabricksConnection &
      MysqlConnection &
      SqlserverConnection &
      MotherDuckConnection &
      S3Connection &
      GCSConnection &
      AzureConnection &
      DucklakeConnection);
   type: HTMLInputTypeAttribute;
   required?: boolean;
   selectOptions?: Array<{ label: string; value: string }>;
   visibleWhen?: { field: string; value: string };
};

export const connectionFieldsByType: Record<
   ConnectionTypeEnum,
   Array<ConnectionField>
> = {
   postgres: [
      {
         label: "Host",
         name: "host",
         type: "text",
         required: false, // Required only if connectionString is not provided
      },
      {
         label: "Port",
         name: "port",
         type: "number",
         required: false, // Required only if connectionString is not provided
      },
      {
         label: "Database Name",
         name: "databaseName",
         type: "text",
         required: false, // Required only if connectionString is not provided
      },
      {
         label: "User Name",
         name: "userName",
         type: "text",
         required: false, // Required only if connectionString is not provided
      },
      {
         label: "Password",
         name: "password",
         type: "password",
         required: false, // Required only if connectionString is not provided
      },
      {
         label: "Connection String",
         name: "connectionString",
         type: "text",
         required: false,
      },
   ],
   bigquery: [
      {
         label: "Project ID",
         name: "defaultProjectId",
         type: "text",
         required: false,
      },
      {
         label: "Billing Project ID",
         name: "billingProjectId",
         type: "text",
         required: false,
      },
      {
         label: "Location",
         name: "location",
         type: "text",
         required: false,
      },
      {
         label: "Service Account Key JSON",
         name: "serviceAccountKeyJson",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Maximum Bytes Billed",
         name: "maximumBytesBilled",
         type: "text",
         required: false,
      },
      {
         label: "Query Timeout Milliseconds",
         name: "queryTimeoutMilliseconds",
         type: "text",
         required: false,
      },
      {
         label: "Database Metadata",
         name: "dbmeta",
         type: "text",
         required: false,
         selectOptions: [
            { label: "No", value: "false" },
            { label: "Yes", value: "true" },
         ],
      },
   ],
   snowflake: [
      {
         label: "Account",
         name: "account",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Username",
         name: "username",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Password",
         name: "password",
         type: "password",
         required: false, // Either password or privateKey is required
      },
      {
         label: "Role",
         name: "role",
         type: "text",
         required: false,
      },
      {
         label: "Warehouse",
         name: "warehouse",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Database",
         name: "database",
         type: "text",
         required: false,
      },
      {
         label: "Schema",
         name: "schema",
         type: "text",
         required: false,
      },
      {
         label: "Response Timeout Milliseconds",
         name: "responseTimeoutMilliseconds",
         type: "text",
         required: false,
      },
      {
         label: "Private Key",
         name: "privateKey",
         type: "password",
         required: false, // Either password or privateKey is required
      },
      {
         label: "Private Key Passphrase",
         name: "privateKeyPass",
         type: "password",
         required: false,
      },
   ],
   trino: [
      {
         label: "Server",
         name: "server",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Port",
         name: "port",
         type: "number",
         required: false,
      },
      {
         label: "Catalog",
         name: "catalog",
         type: "text",
         required: false,
      },
      {
         label: "Schema",
         name: "schema",
         type: "text",
         required: false,
      },
      {
         label: "User",
         name: "user",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Password",
         name: "password",
         type: "password",
         required: false, // Required for HTTPS unless peakaKey is used
      },
      {
         label: "Peaka Key",
         name: "peakaKey",
         type: "password",
         required: false, // Can be used instead of password for HTTPS
      },
   ],
   databricks: [
      {
         label: "Host",
         name: "host",
         type: "text",
         required: true,
      },
      {
         label: "HTTP Path",
         name: "path",
         type: "text",
         required: true,
      },
      {
         label: "Access Token",
         name: "token",
         type: "password",
         required: false, // Either token or OAuth client credentials required
      },
      {
         label: "OAuth Client ID",
         name: "oauthClientId",
         type: "text",
         required: false, // Required with oauthClientSecret if no token
      },
      {
         label: "OAuth Client Secret",
         name: "oauthClientSecret",
         type: "password",
         required: false, // Required with oauthClientId if no token
      },
      {
         label: "Default Catalog",
         name: "defaultCatalog",
         type: "text",
         required: false,
      },
      {
         label: "Default Schema",
         name: "defaultSchema",
         type: "text",
         required: false,
      },
   ],
   mysql: [
      {
         label: "Host",
         name: "host",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Port",
         name: "port",
         type: "number",
         required: true, // Always required
      },
      {
         label: "User",
         name: "user",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Password",
         name: "password",
         type: "password",
         required: true, // Always required
      },
      {
         label: "Database",
         name: "database",
         type: "text",
         required: true, // Always required
      },
   ],
   sqlserver: [
      {
         label: "Server",
         name: "server",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Port",
         name: "port",
         type: "number",
         required: false, // Required unless an instance name locates the server
      },
      {
         label: "Database",
         name: "database",
         type: "text",
         required: true, // Always required
      },
      {
         label: "User",
         name: "user",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Password",
         name: "password",
         type: "password",
         required: true, // Always required
      },
      {
         label: "Encrypt",
         name: "encrypt",
         type: "text",
         required: false,
         selectOptions: [
            { label: "Yes", value: "true" },
            { label: "No", value: "false" },
         ],
      },
      {
         label: "Trust server certificate",
         name: "trustServerCertificate",
         type: "text",
         required: false,
         selectOptions: [
            { label: "No", value: "false" },
            { label: "Yes", value: "true" },
         ],
      },
      {
         label: "Host name in certificate",
         name: "hostNameInCertificate",
         type: "text",
         required: false,
      },
      {
         label: "Instance name",
         name: "instanceName",
         type: "text",
         required: false,
      },
   ],
   // DuckDB connections use attached databases configured via duckdbConnection.attachedDatabases
   duckdb: [],
   motherduck: [
      {
         label: "Access Token",
         name: "accessToken",
         type: "text",
         required: true, // Always required
      },
      {
         label: "Database",
         name: "database",
         type: "text",
         required: false,
      },
   ],
   // DuckLake uses custom form rendering (catalog + storage dropdowns)
   ducklake: [],
   // Publisher connections are defined in publisher.config.json, not built from
   // this form (see uiCreatableConnectionTypes).
   publisher: [],
};

export const attributesFieldName: Record<ConnectionTypeEnum, string> = {
   postgres: "postgresConnection",
   bigquery: "bigqueryConnection",
   snowflake: "snowflakeConnection",
   trino: "trinoConnection",
   databricks: "databricksConnection",
   mysql: "mysqlConnection",
   sqlserver: "sqlserverConnection",
   duckdb: "duckdbConnection",
   motherduck: "motherduckConnection",
   ducklake: "ducklakeConnection",
   publisher: "publisherConnection",
};

/**
 * Fields the form collects as text that the API declares as another type.
 * `FormData` yields strings, and the server passes a connection's fields to
 * its driver unchanged, so a port of "1433" or an encrypt of "true" would
 * reach a driver that reads only a number or a boolean. Keyed by connection
 * type; a type absent here sends what the form collected.
 */
const TYPED_FIELDS: Partial<
   Record<ConnectionTypeEnum, Record<string, "integer" | "boolean">>
> = {
   bigquery: {
      dbmeta: "boolean",
   },
   sqlserver: {
      port: "integer",
      encrypt: "boolean",
      trustServerCertificate: "boolean",
   },
};

/**
 * Optional text fields the edit form submits as "" when left empty, which
 * the server must not store as a value: the SQL Server connector treats a
 * defined `instanceName` as "locate through SQL Browser" and drops the port,
 * and a defined `hostNameInCertificate` as the name to check the certificate
 * against. An empty one is left out of the payload instead.
 */
const BLANK_MEANS_UNSET: Partial<Record<ConnectionTypeEnum, string[]>> = {
   sqlserver: ["hostNameInCertificate", "instanceName"],
};

/**
 * The connection config to send, with each field the API types as an integer
 * or a boolean converted from the form's string, and each optional field in
 * {@link BLANK_MEANS_UNSET} left out when blank. A value that does not parse
 * is sent as collected, so the server's validation names it rather than a
 * silent `NaN`.
 */
export function typedConnectionConfig(
   type: ConnectionTypeEnum,
   config: Record<string, string>,
): Record<string, unknown> {
   const typed = TYPED_FIELDS[type];
   const blankMeansUnset = BLANK_MEANS_UNSET[type];
   if (!typed && !blankMeansUnset) return config;
   const out: Record<string, unknown> = { ...config };
   for (const name of blankMeansUnset ?? []) {
      if (out[name] === "") delete out[name];
   }
   for (const [name, kind] of Object.entries(typed ?? {})) {
      const value = config[name];
      if (value === undefined) continue;
      // The edit form submits "" for a field left empty, and Number("") is
      // 0, which the server would read as a port.
      if (value === "") {
         delete out[name];
         continue;
      }
      if (kind === "integer") {
         const n = Number(value);
         if (Number.isInteger(n)) out[name] = n;
      } else if (value === "true" || value === "false") {
         out[name] = value === "true";
      }
   }
   return out;
}

/** Whether a stored SQL Server config signs in as a Microsoft Entra service principal. */
export function isSqlServerServicePrincipal(
   type: ConnectionTypeEnum,
   storedConfig: Record<string, unknown> | undefined,
): boolean {
   return (
      type === "sqlserver" &&
      storedConfig?.authentication === "azure-service-principal"
   );
}

/**
 * Fields the edit form must not ask for, given the stored config: a SQL
 * Server service principal signs in without a `user`, so the box the form
 * renders for a SQL login is left optional rather than blocking Save.
 */
export function editFieldNotRequired(
   type: ConnectionTypeEnum,
   fieldName: string,
   storedConfig: Record<string, unknown> | undefined,
): boolean {
   return (
      fieldName === "user" && isSqlServerServicePrincipal(type, storedConfig)
   );
}

/**
 * Connection types the Add/Edit dialogs offer as creatable. `publisher` proxy
 * connections are configured in publisher.config.json rather than through the
 * UI, so they are a valid ConnectionTypeEnum but not a form choice.
 */
export const uiCreatableConnectionTypes = Object.values(
   ConnectionTypeEnum,
).filter((type) => type !== ConnectionTypeEnum.Publisher);

// Mapping for attached database types to their connection field names
export const attachedDatabaseConnectionFieldName: Record<string, string> = {
   postgres: "postgresConnection",
   bigquery: "bigqueryConnection",
   snowflake: "snowflakeConnection",
   gcs: "gcsConnection",
   s3: "s3Connection",
   azure: "azureConnection",
};

// Fields for S3 attached database
export const s3AttachedDatabaseFields: Array<ConnectionField> = [
   {
      label: "Credential Provider",
      name: "provider" as keyof S3Connection,
      type: "text",
      required: false,
      selectOptions: [
         { label: "Access key pair", value: "config" },
         { label: "Host credential chain", value: "credential_chain" },
      ],
   },
   // Neither key is `required` any more, because under `credential_chain` there is
   // no key to give and a hidden-but-required field blocks submit with nothing on
   // screen to fix. Presence is enforced where it can be conditional instead: each
   // dialog checks the pair on the `config` path, in BOTH the DuckLake storage
   // branch and the attached-database branch. Server-side, a keyless `config`
   // storage DESTINATION is rejected at config load; a DuckLake connection or an
   // attached database still fails at attach, because a load-time throw there would
   // take the whole environment down with it.
   {
      label: "Access Key ID",
      name: "accessKeyId" as keyof S3Connection,
      type: "text",
      required: false,
      visibleWhen: { field: "provider", value: "config" },
   },
   {
      label: "Secret Access Key",
      name: "secretAccessKey" as keyof S3Connection,
      type: "password",
      required: false,
      visibleWhen: { field: "provider", value: "config" },
   },
   {
      label: "Credential Chain",
      name: "chain" as keyof S3Connection,
      type: "text",
      required: false,
      visibleWhen: { field: "provider", value: "credential_chain" },
   },
   {
      label: "Region",
      name: "region" as keyof S3Connection,
      type: "text",
      required: false,
   },
   {
      label: "Endpoint",
      name: "endpoint" as keyof S3Connection,
      type: "text",
      required: false,
   },
   {
      label: "Session Token",
      name: "sessionToken" as keyof S3Connection,
      type: "password",
      required: false,
      visibleWhen: { field: "provider", value: "config" },
   },
];

// Fields for GCS attached database
export const gcsAttachedDatabaseFields: Array<ConnectionField> = [
   {
      label: "Key ID",
      name: "keyId" as keyof GCSConnection,
      type: "text",
      required: true,
   },
   {
      label: "Secret",
      name: "secret" as keyof GCSConnection,
      type: "password",
      required: true,
   },
];

// Fields for Azure ADLS attached database
export const azureAttachedDatabaseFields: Array<ConnectionField> = [
   {
      label: "Auth Type",
      name: "authType" as keyof AzureConnection,
      type: "text",
      required: true,
      selectOptions: [
         { label: "SAS Token", value: "sas_token" },
         { label: "Service Principal (SPN)", value: "service_principal" },
      ],
   },
   {
      label: "SAS URL (e.g. https://account.blob.core.windows.net/container/file.parquet?sp=r&st=...)",
      name: "sasUrl" as keyof AzureConnection,
      type: "text",
      required: false,
      visibleWhen: { field: "authType", value: "sas_token" },
   },
   {
      label: "Tenant ID",
      name: "tenantId" as keyof AzureConnection,
      type: "text",
      required: false,
      visibleWhen: { field: "authType", value: "service_principal" },
   },
   {
      label: "Client ID",
      name: "clientId" as keyof AzureConnection,
      type: "text",
      required: false,
      visibleWhen: { field: "authType", value: "service_principal" },
   },
   {
      label: "Client Secret",
      name: "clientSecret" as keyof AzureConnection,
      type: "password",
      required: false,
      visibleWhen: { field: "authType", value: "service_principal" },
   },
   {
      label: "Account Name",
      name: "accountName" as keyof AzureConnection,
      type: "text",
      required: false,
      visibleWhen: { field: "authType", value: "service_principal" },
   },
   {
      label: "File URL (e.g. abfss://container/path/file.parquet)",
      name: "fileUrl" as keyof AzureConnection,
      type: "text",
      required: false,
      visibleWhen: { field: "authType", value: "service_principal" },
   },
];

// Helper to get fields for attached database types
export function getAttachedDatabaseFields(
   dbType: string,
): Array<ConnectionField> {
   // For types that exist in ConnectionTypeEnum, use connectionFieldsByType
   if (
      dbType === "postgres" ||
      dbType === "bigquery" ||
      dbType === "snowflake"
   ) {
      return connectionFieldsByType[dbType as ConnectionTypeEnum] || [];
   }
   // For S3
   if (dbType === "s3") {
      return s3AttachedDatabaseFields;
   }
   // For GCS
   if (dbType === "gcs") {
      return gcsAttachedDatabaseFields;
   }
   // For Azure ADLS
   if (dbType === "azure") {
      return azureAttachedDatabaseFields;
   }
   return [];
}
