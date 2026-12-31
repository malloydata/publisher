// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The class of every `Connection` field in the OpenAPI schema, per
 * connection type: what a stored table's address may read of a connection
 * (docs/addressing-design.md §1.3).
 *
 * | Class       | Hashed | What it holds                                                    |
 * |-------------|--------|------------------------------------------------------------------|
 * | `identity`  | yes    | where the data is: host, port, database, account, project, catalog, schema |
 * | `session`   | yes    | session settings that change the values a query computes          |
 * | `principal` | never  | who reaches the data: a user, a role, an auth client, a grant     |
 * | `cost`      | never  | how a query runs or is reached: compute, billing, limits, timeouts, pools, routes, transport |
 * | `metadata`  | never  | bookkeeping that says nothing of the data                         |
 * | `secret`    | never  | passwords, keys, tokens, and `setupSQL`                           |
 *
 * Deny by default: a key this table does not name is never hashed
 * (stored_identity.ts logs it once). Classing a field is what brings it in,
 * and a change of class moves addresses, so it is a new `storedIdentity`
 * version. `connection_classes.spec.ts` fails when the OpenAPI schema gains
 * a field this table does not class.
 *
 * The connection's `name` is `metadata` here: the address hashes the name
 * beside the stored identity.
 */

export type FieldClass =
   | "identity"
   | "session"
   | "principal"
   | "cost"
   | "metadata"
   | "secret";

/**
 * A schema object's fields: each a class (covering the field's whole value),
 * a nested object's table, or, in a one-element array, the table of each
 * element of an array of objects.
 */
export type ClassTable = {
   readonly [field: string]: FieldClass | ClassTable | readonly [ClassTable];
};

const POSTGRES: ClassTable = {
   host: "identity",
   port: "identity",
   databaseName: "identity",
   // Read for its host, port, database and non-secret parameters only
   // (stored_identity.ts); its userinfo and secret parameters are dropped.
   connectionString: "identity",
   userName: "principal",
   password: "secret",
   sslmode: "cost",
   statementTimeoutMilliseconds: "cost",
};

const BIGQUERY: ClassTable = {
   defaultProjectId: "identity",
   // The project an unqualified `dataset.table` resolves in, where it is not
   // the data project; dropped where it is (stored_identity.ts).
   billingProjectId: "identity",
   location: "cost",
   // Never hashed. Its `project_id` alone is read, as the data project when
   // `defaultProjectId` is unset (stored_identity.ts).
   serviceAccountKeyJson: "secret",
   impersonateServiceAccount: "principal",
   maximumBytesBilled: "cost",
   queryTimeoutMilliseconds: "cost",
   dbmeta: "metadata",
};

const SNOWFLAKE: ClassTable = {
   account: "identity",
   database: "identity",
   schema: "identity",
   username: "principal",
   role: "principal",
   password: "secret",
   privateKey: "secret",
   privateKeyPass: "secret",
   warehouse: "cost",
   responseTimeoutMilliseconds: "cost",
};

const TRINO: ClassTable = {
   server: "identity",
   port: "identity",
   catalog: "identity",
   schema: "identity",
   user: "principal",
   password: "secret",
   peakaKey: "secret",
};

const DATABRICKS: ClassTable = {
   host: "identity",
   defaultCatalog: "identity",
   defaultSchema: "identity",
   path: "cost",
   oauthClientId: "principal",
   token: "secret",
   oauthClientSecret: "secret",
   // Never hashed: it can carry a credential. A connection with any has no
   // identity of its own and takes the D3 digest (stored_identity.ts).
   setupSQL: "secret",
};

const MYSQL: ClassTable = {
   host: "identity",
   port: "identity",
   database: "identity",
   user: "principal",
   password: "secret",
};

const SQLSERVER: ClassTable = {
   server: "identity",
   port: "identity",
   database: "identity",
   instanceName: "identity",
   user: "principal",
   authentication: "principal",
   tenantId: "principal",
   clientId: "principal",
   password: "secret",
   clientSecret: "secret",
   encrypt: "cost",
   trustServerCertificate: "cost",
   hostNameInCertificate: "cost",
};

const GCS: ClassTable = {
   keyId: "principal",
   secret: "secret",
};

const S3: ClassTable = {
   // A custom endpoint (MinIO, R2) decides which store a bucket name names.
   endpoint: "identity",
   region: "cost",
   provider: "principal",
   chain: "principal",
   accessKeyId: "principal",
   secretAccessKey: "secret",
   sessionToken: "secret",
};

const AZURE: ClassTable = {
   accountName: "identity",
   // Read without its query, which holds the SAS.
   sasUrl: "identity",
   fileUrl: "identity",
   authType: "principal",
   tenantId: "principal",
   clientId: "principal",
   clientSecret: "secret",
};

const AZURE_STORAGE: ClassTable = {
   accountName: "identity",
   provider: "principal",
   chain: "principal",
   tenantId: "principal",
   clientId: "principal",
   clientSecret: "secret",
};

const ATTRIBUTES: ClassTable = {
   dialectName: "metadata",
   isPool: "metadata",
   canPersist: "metadata",
   canStream: "metadata",
};

const ATTACHED_DATABASE: ClassTable = {
   name: "identity",
   type: "identity",
   attributes: ATTRIBUTES,
   bigqueryConnection: BIGQUERY,
   snowflakeConnection: SNOWFLAKE,
   postgresConnection: POSTGRES,
   gcsConnection: GCS,
   s3Connection: S3,
   azureConnection: AZURE,
};

const DUCKDB: ClassTable = {
   attachedDatabases: [ATTACHED_DATABASE],
   // As Databricks': a connection with any takes the D3 digest.
   setupSQL: "secret",
};

const MOTHERDUCK: ClassTable = {
   // Named per organization, which only the token knows: a MotherDuck
   // connection always takes the D3 digest (stored_identity.ts).
   database: "identity",
   accessToken: "secret",
};

const DUCKLAKE: ClassTable = {
   storage: {
      bucketUrl: "identity",
      s3Connection: S3,
      gcsConnection: GCS,
      azureConnection: AZURE_STORAGE,
   },
   catalog: {
      postgresConnection: POSTGRES,
      metadataSchema: "identity",
   },
   // A storage destination's setting, ignored on a connection.
   destinationSchema: "metadata",
   // What a managed view may read, and whether it may write: grants.
   readableSchemas: "principal",
   readOnly: "principal",
};

const PUBLISHER: ClassTable = {
   // Read without its userinfo, query and fragment.
   connectionUri: "identity",
   accessToken: "secret",
};

const PROXY: ClassTable = {
   // A network route to the same database.
   type: "cost",
   ssh: {
      host: "cost",
      port: "cost",
      username: "principal",
      privateKey: "secret",
      privateKeyPass: "secret",
      hostKey: "metadata",
   },
};

/** Each connection type's own configuration object, by type. */
export const TYPE_CONFIG_FIELD = Object.freeze({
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
} as const);

export type ClassedConnectionType = keyof typeof TYPE_CONFIG_FIELD;

/** The class of every field of the OpenAPI `Connection` schema. */
export const CONNECTION_CLASSES: ClassTable = Object.freeze({
   type: "identity",
   name: "metadata",
   resource: "metadata",
   withheldFields: "metadata",
   // A managed DuckLake connection's session sets `search_path` to its
   // catalog, which decides the table an unqualified name reads. Refused on
   // any other type (connection_config.ts).
   managed: "session",
   fingerprint: "metadata",
   configEtag: "metadata",
   // A host's own name for the database: copied to what is built, never read.
   targetTag: "metadata",
   queryMetadata: "metadata",
   queryMetadataEnforced: "metadata",
   attributes: ATTRIBUTES,
   sessionLimit: "cost",
   queryPoolSize: "cost",
   buildPoolSize: "cost",
   buildStatementTimeoutMs: "cost",
   pooler: "cost",
   proxy: PROXY,
   postgresConnection: POSTGRES,
   bigqueryConnection: BIGQUERY,
   snowflakeConnection: SNOWFLAKE,
   trinoConnection: TRINO,
   databricksConnection: DATABRICKS,
   mysqlConnection: MYSQL,
   sqlserverConnection: SQLSERVER,
   duckdbConnection: DUCKDB,
   motherduckConnection: MOTHERDUCK,
   ducklakeConnection: DUCKLAKE,
   publisherConnection: PUBLISHER,
} satisfies ClassTable);

/** Whether `field` holds a class, as against a nested table. */
export function isFieldClass(
   field: FieldClass | ClassTable | readonly [ClassTable],
): field is FieldClass {
   return typeof field === "string";
}

/** The classes the stored identity hashes. */
export const HASHED_CLASSES: ReadonlySet<FieldClass> = new Set([
   "identity",
   "session",
]);
