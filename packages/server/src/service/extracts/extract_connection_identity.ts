// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The identity of a connection an extract reads, as its physical name hashes
 * it (extract_name.ts): which dataset the connection reaches, and nothing
 * that only says who reaches it.
 *
 * Parity: the fields are those Credible's `ConnectionConfigFingerprinter`
 * reads per backend, so the two systems agree on when a connection points at
 * other data (Credible `docs/persistence.md` §5 rule 2: dataset identity
 * only). It is computed here, per connection, never taken from the host's
 * stamped `fingerprint`, which covers a whole project's connection set: any
 * edit to any connection would rename every extract.
 *
 * | Type       | Identity                                                        |
 * |------------|-----------------------------------------------------------------|
 * | snowflake  | account, database, schema                                       |
 * | bigquery   | the data project: `defaultProjectId`, else the key's `project_id` |
 * | postgres   | host, port, database (a connection string's, its userinfo and query dropped) |
 * | trino      | server, port, catalog, schema                                   |
 * | databricks | host, defaultCatalog, defaultSchema                             |
 * | mysql      | host, port, database                                            |
 * | sqlserver  | server and port, or instance; database                          |
 * | motherduck | database                                                        |
 * | ducklake   | the data path (bucketUrl), metadataSchema, the catalog database's host, port and name |
 * | duckdb     | its name, and each attachment's identity (an Azure one: host, container, path, its SAS dropped) |
 * | other      | the whole configuration, every secret field dropped (logged once) |
 *
 * Never a credential: no password, key, token, SAS, client secret or access
 * token. A connection's Malloy digest would not do: Postgres's hashes its
 * `connectionString`, which can carry the password, and several hash the
 * user, so a rotation would rename and rebuild every extract on it.
 *
 * Never the principal either: no user, Snowflake role, impersonated service
 * account or auth client. An extract holds what the principal that built it
 * could see; row visibility by principal is the reader's gates' business, at
 * query time. Changing the principal is how credentials rotate, and the next
 * build writes what the new one sees, under the same name.
 *
 * Left out too: compute and billing (a Snowflake warehouse, a Databricks
 * HTTP path, a BigQuery billing project and location, limits), which decide
 * what a query costs, never which rows it reads; and `setupSQL`, which can
 * carry a secret (`CREATE SECRET … KEY_ID …`) and sets session state, not
 * which dataset is read. An extract query names its tables in full.
 */

import type { components } from "../../api";
import { logger } from "../../logger";
import { toPublicConnection } from "../connection_public_view";

type ApiConnection = components["schemas"]["Connection"];

/** `url` with no userinfo, query or fragment: where it points, never how it signs in. */
function withoutCredentials(url: string): string {
   try {
      const u = new URL(url);
      return `${u.protocol}//${u.hostname}${u.port ? `:${u.port}` : ""}${u.pathname}`;
   } catch {
      return url.replace(/\?.*$/, "").replace(/\/\/[^/@]*@/, "//");
   }
}

/** A Postgres connection string's host, port and database; never its userinfo or parameters. */
function postgresTarget(
   connectionString: string,
): Record<string, string | undefined> {
   try {
      const url = new URL(connectionString);
      return {
         host: url.hostname || undefined,
         port: url.port || undefined,
         database:
            decodeURIComponent(url.pathname.replace(/^\//, "")) || undefined,
      };
   } catch {
      // A libpq keyword string (`host=… dbname=…`): those keys, never its password.
      const fields: Record<string, string | undefined> = {};
      for (const m of connectionString.matchAll(/(\w+)\s*=\s*('[^']*'|\S+)/g)) {
         const key = m[1].toLowerCase();
         const value = m[2].replace(/^'|'$/g, "");
         if (key === "host" || key === "hostaddr") fields.host = value;
         if (key === "port") fields.port = value;
         if (key === "dbname") fields.database = value;
      }
      return fields;
   }
}

type PostgresConfig = components["schemas"]["PostgresConnection"];

function postgresIdentity(p: PostgresConfig | undefined): unknown {
   const fromString = p?.connectionString
      ? postgresTarget(p.connectionString)
      : {};
   return {
      host: p?.host ?? fromString.host,
      port: String(p?.port ?? fromString.port ?? 5432),
      database: p?.databaseName ?? fromString.database,
   };
}

/** A service account key's `project_id`: the project it belongs to, never its secret. */
function keyProject(keyJson: string | undefined): string | undefined {
   if (!keyJson) return undefined;
   try {
      const project = (JSON.parse(keyJson) as { project_id?: unknown })
         .project_id;
      return typeof project === "string" ? project : undefined;
   } catch {
      return undefined;
   }
}

type AttachedDatabase = NonNullable<
   NonNullable<ApiConnection["duckdbConnection"]>["attachedDatabases"]
>[number];

function attachmentIdentity(a: AttachedDatabase): unknown {
   const azure = a.azureConnection;
   const url = azure?.fileUrl ?? azure?.sasUrl;
   return {
      name: a.name,
      type: a.type,
      ...(a.postgresConnection
         ? { postgres: postgresIdentity(a.postgresConnection) }
         : {}),
      ...(a.bigqueryConnection
         ? {
              project:
                 a.bigqueryConnection.defaultProjectId ??
                 keyProject(a.bigqueryConnection.serviceAccountKeyJson),
           }
         : {}),
      ...(a.snowflakeConnection
         ? {
              snowflake: [
                 a.snowflakeConnection.account,
                 a.snowflakeConnection.database,
                 a.snowflakeConnection.schema,
              ],
           }
         : {}),
      // An Azure URL is host, container and path; its SAS is the query.
      ...(url ? { azure: withoutCredentials(url) } : {}),
   };
}

/** Top-level fields that change on any edit, a rotation included, or that say nothing of the data. */
const NOT_IDENTITY = new Set([
   "withheldFields",
   "fingerprint",
   "configEtag",
   "resource",
   "attributes",
   "queryMetadata",
   "queryMetadataEnforced",
]);

/** The types already warned about, so an unknown one logs once. */
const warned = new Set<string>();

/** The dataset-locating fields of `config`, by connection type. */
function locatingFields(config: ApiConnection): unknown {
   switch (config.type) {
      case "postgres":
         return postgresIdentity(config.postgresConnection);
      case "bigquery": {
         const b = config.bigqueryConnection;
         return {
            project:
               b?.defaultProjectId ?? keyProject(b?.serviceAccountKeyJson),
         };
      }
      case "snowflake": {
         const s = config.snowflakeConnection;
         return {
            account: s?.account,
            database: s?.database,
            schema: s?.schema,
         };
      }
      case "trino": {
         const t = config.trinoConnection;
         return {
            server: t?.server,
            port: t?.port,
            catalog: t?.catalog,
            schema: t?.schema,
         };
      }
      case "mysql": {
         const m = config.mysqlConnection;
         return { host: m?.host, port: m?.port, database: m?.database };
      }
      case "databricks": {
         const d = config.databricksConnection;
         return {
            host: d?.host,
            catalog: d?.defaultCatalog,
            schema: d?.defaultSchema,
         };
      }
      case "sqlserver": {
         const s = config.sqlserverConnection;
         return {
            server: s?.server,
            ...(s?.instanceName
               ? { instance: s.instanceName }
               : { port: s?.port }),
            database: s?.database,
         };
      }
      case "motherduck":
         return { database: config.motherduckConnection?.database };
      case "ducklake": {
         const d = config.ducklakeConnection;
         const catalog = d?.catalog?.postgresConnection;
         return {
            dataPath: (d?.storage as { bucketUrl?: string } | undefined)
               ?.bucketUrl,
            metadataSchema: d?.catalog?.metadataSchema,
            catalog: {
               host: catalog?.host,
               port: String(catalog?.port ?? 5432),
               database: catalog?.databaseName,
            },
         };
      }
      case "duckdb":
         return {
            name: config.name,
            attached: (config.duckdbConnection?.attachedDatabases ?? []).map(
               attachmentIdentity,
            ),
         };
      default: {
         // A type this map does not know: its whole configuration, as the
         // API would show it (no secret field), less what changes on any edit.
         const type = String(config.type);
         if (!warned.has(type)) {
            warned.add(type);
            logger.warn(
               "An extract reads a connection type with no dataset identity of its own; its whole non-secret configuration names the extract's table",
               { code: "M_UNKNOWN_BACKEND", connectionType: type },
            );
         }
         return Object.fromEntries(
            Object.entries(toPublicConnection(config)).filter(
               ([key]) => !NOT_IDENTITY.has(key),
            ),
         );
      }
   }
}

/**
 * The identity of connection `name` (configured as `config`) for an
 * extract's physical name: its type and its dataset-locating fields. Holds
 * no credential and no principal.
 */
export function extractConnectionIdentity(
   name: string,
   config: ApiConnection | undefined,
): string {
   if (!config) return JSON.stringify(["unconfigured", name]);
   return JSON.stringify([config.type ?? "unknown", locatingFields(config)]);
}
