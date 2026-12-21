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
 * | trino      | the coordinator's host and port, catalog, schema                |
 * | databricks | host, defaultCatalog, defaultSchema. One with any `setupSQL` has none |
 * | mysql      | host, port, database                                            |
 * | sqlserver  | server and port, or instance; database                          |
 * | ducklake   | the data path (bucketUrl), metadataSchema, the catalog database's host, port and name |
 * | duckdb     | its name; each attachment's target, from its config (credentials dropped). One with any `setupSQL` has none |
 * | publisher  | the remote connection's URI, credentials dropped                |
 * | other      | the whole configuration, every secret field and URL credential dropped (logged once) |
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
 * build writes what the new one sees, under the same name. What the principal
 * changes about name resolution (a Postgres `$user` schema, a `search_path`
 * in a connection's options or `setupSQL`) cannot reach an extract: its
 * query must name every table in full (`extract-table-unqualified`,
 * extract_scan.ts), so only these fields decide what it reads.
 *
 * Left out too: compute and billing (a Snowflake warehouse, a Databricks
 * HTTP path, a BigQuery billing project and location, limits), which decide
 * what a query costs, never which rows it reads; and `setupSQL`, which can
 * carry a secret (`CREATE SECRET … KEY_ID …`) and sets session state, not
 * which dataset a fully named table is. On DuckDB it can also attach or
 * select the data a name reads, and it is not read yet, so a DuckDB
 * connection with any `setupSQL` has no identity. Nor has a Databricks one:
 * a `USE SCHEMA` in it changes which table an unqualified name in a
 * `.sql()` read is, which the full-name check (`.table()` reads only) does
 * not see, and a `SET TIME ZONE` or an ANSI-mode setting changes the values
 * a query computes. The HTTP path is left out as compute, though a classic
 * cluster's own Hive metastore (`hive_metastore`) is reached through it: a
 * table there is named by the workspace host and its catalog, not the
 * cluster.
 *
 * Refused, with the field to set, rather than guessed: a connection whose
 * identity would not tell one dataset from another (BigQuery with neither a
 * default project nor a key naming one, as with application default
 * credentials; a Postgres connection with no host or database; a DuckLake
 * catalog that is not a Postgres database). And MotherDuck, which cannot be
 * an extract origin yet: its database name is chosen per organization, and
 * the organization is known only to its token, so no field this server can
 * read without a credential tells two organizations' `sales` apart.
 */

import type { components } from "../../api";
import { logger } from "../../logger";
import { toPublicConnection } from "../connections/connection_public_view";
import { TablePath } from "../core/quoting";
import { databricksHostName } from "./databricks_names";
import { trinoPathPrefix } from "../connections/types/trino_session";

type ApiConnection = components["schemas"]["Connection"];

/**
 * A connection's identity; or the fields it lacks to have one; or why the
 * configuration it has is not read for one (a DuckDB `setupSQL`), as a
 * clause after the connection's name; or, for a
 * kind no configuration gives one (MotherDuck), why it cannot be an origin.
 */
export type ConnectionIdentity =
   | { identity: string }
   | { missing: string[] }
   | { unread: string }
   | { unsupported: string };

/**
 * Why a MotherDuck connection is never an extract's origin, for now: the
 * contract's `why` of `extract-origin-unsupported` for MotherDuck.
 */
export const MOTHERDUCK_UNSUPPORTED =
   "MotherDuck cannot be an extract origin yet: Publisher cannot tell which organization its token reaches, and an extract's table name hashes the dataset it reads";

/**
 * A `publisher` proxy's remote, from its `connectionUri`: the base URL (its
 * origin and the path before `/environments/`), the remote environment and
 * the remote connection; undefined when the URI does not name them.
 */
export function remoteOfPublisherUri(
   uri: string | undefined,
): { base: string; environment: string; connection: string } | undefined {
   if (!uri) return undefined;
   let url: URL;
   try {
      url = new URL(uri);
   } catch {
      return undefined;
   }
   const match = /^(.*?)\/environments\/([^/]+)\/connections\/([^/]+)\/?$/.exec(
      url.pathname,
   );
   if (!match) return undefined;
   return {
      base: `${url.protocol}//${url.host.toLowerCase()}${match[1]}`,
      environment: decodeURIComponent(match[2]),
      connection: decodeURIComponent(match[3]),
   };
}

/** `url` with no userinfo, query or fragment: where it points, never how it signs in. */
export function withoutCredentials(url: string): string {
   try {
      const u = new URL(url);
      // `u.pathname` is already in URL form, as `u` parsed it.
      // eslint-disable-next-line no-restricted-syntax
      if (u.protocol === "file:") return `file://${u.pathname}`;
      return `${u.protocol}//${u.hostname}${u.port ? `:${u.port}` : ""}${u.pathname}`;
   } catch {
      return url
         .replace(/[?#].*$/, "")
         .replace(/^([a-z][a-z0-9+.-]*:\/\/)[^/@]*@/i, "$1");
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

function postgresIdentity(p: PostgresConfig | undefined): {
   host?: string;
   port: string;
   database?: string;
} {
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
      return typeof project === "string" && project !== ""
         ? project
         : undefined;
   } catch {
      return undefined;
   }
}

/**
 * A BigQuery connection's data project, which its identity names and an
 * unqualified table resolves in: `defaultProjectId`, else its key's
 * `project_id`; undefined when it names none.
 */
export function bigQueryDataProject(
   config: ApiConnection | undefined,
): string | undefined {
   const b = config?.bigqueryConnection;
   return b?.defaultProjectId ?? keyProject(b?.serviceAccountKeyJson);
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
                 snowflakeAccountName(a.snowflakeConnection.account),
                 TablePath.settingName(
                    a.snowflakeConnection.database,
                    "snowflake",
                 ),
                 TablePath.settingName(
                    a.snowflakeConnection.schema,
                    "snowflake",
                 ),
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
   // How many sessions, and how they are shared: not which data.
   "sessionLimit",
   "queryPoolSize",
   "buildPoolSize",
   "pooler",
   "buildStatementTimeoutMs",
]);

/** `value` with every string that reads as a URL stripped of its credentials. */
function urlsWithoutCredentials(value: unknown): unknown {
   if (typeof value === "string") {
      return /^[a-z][a-z0-9+.-]*:\/\//i.test(value)
         ? withoutCredentials(value)
         : value;
   }
   if (Array.isArray(value)) return value.map(urlsWithoutCredentials);
   if (value && typeof value === "object") {
      return Object.fromEntries(
         Object.entries(value).map(([k, v]) => [k, urlsWithoutCredentials(v)]),
      );
   }
   return value;
}

/**
 * A Snowflake account setting as the account it names: lower-cased, its
 * userinfo ({@link withoutCredentials}), scheme,
 * `.snowflakecomputing.com` host suffix and any path dropped, and
 * `.privatelink` (a network route to the same account) dropped. Undefined
 * for an unset or blank setting. An account reachable under two identifiers
 * (its locator and its organization name) still reads as two: that keeps
 * two tables where one would do, never one where two are needed.
 */
export function snowflakeAccountName(
   account: string | null | undefined,
): string | undefined {
   if (account === undefined || account === null) return undefined;
   const trimmed = account.trim();
   const name = (
      /^[a-z][a-z0-9+.-]*:\/\//i.test(trimmed)
         ? withoutCredentials(trimmed)
         : trimmed
   )
      .toLowerCase()
      .replace(/^[a-z][a-z0-9+.-]*:\/\//, "")
      .replace(/^[^/]*@/, "")
      .replace(/[/?#].*$/, "")
      .replace(/\.snowflakecomputing\.com$/, "")
      .replace(/\.privatelink$/, "");
   return name === "" ? undefined : name;
}

/**
 * A Trino coordinator as the cluster it names: the server URL's host,
 * lower-cased, the port it is reached on (the URL's, else the `port`
 * setting, else the scheme's default, as the driver merges them), and its
 * path, when it has one (a gateway that routes to clusters by prefix), its
 * trailing slash dropped. Its userinfo, scheme and query are dropped, so
 * `http://Trino:8080` and `https://user:pass@trino:8080/` name one cluster
 * and `https://gw/a` and `https://gw/b` two. A server that is not a URL is
 * kept as written, lower-cased.
 */
export function trinoCoordinator(
   server: string | null | undefined,
   port: number | null | undefined,
): { server?: string; port?: string; path?: string } {
   const trimmed = server?.trim();
   if (!trimmed) return {};
   let url: URL;
   try {
      url = new URL(trimmed);
   } catch {
      return {
         server: trimmed.toLowerCase(),
         ...(port ? { port: String(port) } : {}),
      };
   }
   const effective =
      url.port ||
      (port ? String(port) : url.protocol === "https:" ? "443" : "80");
   const path = trinoPathPrefix(url);
   return {
      server: url.hostname.toLowerCase(),
      port: effective,
      ...(path !== "" ? { path } : {}),
   };
}

/** The types already warned about, so an unknown one logs once. */
const warned = new Set<string>();

/** The empty ones of `fields`, when any is: the identity is incomplete without them. */
function requires(
   fields: Record<string, unknown>,
   _type: string,
   /** Why each is needed, for a reader of this module. */
   _why: string,
): { missing: string[] } | undefined {
   const empty = Object.entries(fields)
      .filter(([, v]) => v === undefined || v === null || v === "")
      .map(([k]) => k);
   return empty.length > 0 ? { missing: empty } : undefined;
}

/** The dataset-locating fields of `config`, by connection type, or what it lacks. */
function locatingFields(
   config: ApiConnection,
):
   | { fields: unknown }
   | { missing: string[] }
   | { unread: string }
   | { unsupported: string } {
   switch (config.type) {
      case "postgres": {
         const fields = postgresIdentity(config.postgresConnection);
         return (
            requires(
               { host: fields.host, databaseName: fields.database },
               "postgres",
               "set its host and databaseName",
            ) ?? { fields }
         );
      }
      case "bigquery": {
         // The data project; never the billing project or location, as
         // Credible's fingerprinter.
         const project = bigQueryDataProject(config);
         return (
            requires(
               { defaultProjectId: project },
               "bigquery",
               "set defaultProjectId (application default credentials name no project of their own)",
            ) ?? { fields: { project } }
         );
      }
      case "snowflake": {
         const s = config.snowflakeConnection;
         // As Snowflake resolves them, so two spellings of one dataset
         // (`acme-xy` and `ACME-XY.snowflakecomputing.com`; `sales` and
         // `SALES`) name one extract, and `"sales"` (exact) another.
         const fields = {
            account: snowflakeAccountName(s?.account),
            database: TablePath.settingName(s?.database, "snowflake"),
            schema: TablePath.settingName(s?.schema, "snowflake"),
         };
         return (
            requires(
               { account: fields.account, database: fields.database },
               "snowflake",
               "set its account and database (a schema-qualified name resolves its database there, else in the user's default)",
            ) ?? { fields }
         );
      }
      case "trino": {
         const t = config.trinoConnection;
         const fields = {
            ...trinoCoordinator(t?.server, t?.port),
            catalog: t?.catalog,
            schema: t?.schema,
         };
         return (
            requires(
               { server: fields.server, catalog: t?.catalog },
               "trino",
               "set its server and catalog",
            ) ?? {
               fields,
            }
         );
      }
      case "mysql": {
         const m = config.mysqlConnection;
         const fields = { host: m?.host, port: m?.port, database: m?.database };
         return (
            requires({ host: m?.host }, "mysql", "set its host") ?? { fields }
         );
      }
      case "databricks": {
         const d = config.databricksConnection;
         // A statement in setupSQL can change what a query reads with no
         // change to the fields below: a `USE SCHEMA` moves an unqualified
         // name in a `.sql()` read to another table, and `SET TIME ZONE` or
         // an ANSI-mode setting changes the values it computes. Only a blank
         // setupSQL leaves the identity readable.
         const setupSQL = d?.setupSQL;
         if (typeof setupSQL === "string" && setupSQL.trim()) {
            return {
               unread: `whose setupSQL is not read for an extract's identity yet: an extract cannot read a Databricks connection that has setupSQL, since a statement in it can change what a query reads with no change to the extract's table name (a USE moves an unqualified name to another table; SET TIME ZONE or an ANSI-mode setting changes the values a query computes); set defaultCatalog and defaultSchema instead, or extract from a connection without setupSQL`,
            };
         }
         // As Databricks resolves them, so two spellings of one dataset
         // (`https://ADB-1.net/` and `adb-1.net`; `Sales` and `sales`)
         // name one extract.
         const fields = {
            host: databricksHostName(d?.host),
            catalog: TablePath.settingName(d?.defaultCatalog, "databricks"),
            schema: TablePath.settingName(d?.defaultSchema, "databricks"),
         };
         return (
            requires({ host: fields.host }, "databricks", "set its host") ?? {
               fields,
            }
         );
      }
      case "sqlserver": {
         const s = config.sqlserverConnection;
         // As @malloydata/db-sqlserver's driverConfig reads them: `server`
         // may be `host,port`, whose port is dialed when `port` is unset,
         // and 1433 when neither names one.
         const [host, hostPort] = (s?.server ?? "").split(",", 2);
         const fields = {
            server: host,
            ...(s?.instanceName
               ? { instance: s.instanceName }
               : { port: s?.port ?? (hostPort ? Number(hostPort) : 1433) }),
            database: s?.database,
         };
         return (
            requires(
               { server: s?.server, database: s?.database },
               "sqlserver",
               "set its server and database",
            ) ?? {
               fields,
            }
         );
      }
      case "motherduck":
         // Its database is named per organization, which only its token knows.
         return { unsupported: MOTHERDUCK_UNSUPPORTED };
      case "ducklake": {
         const d = config.ducklakeConnection;
         const catalog = d?.catalog?.postgresConnection;
         // A catalog this server can name only when it is a Postgres database.
         if (!catalog) return { missing: ["catalog.postgresConnection"] };
         const fields = {
            dataPath: (d?.storage as { bucketUrl?: string } | undefined)
               ?.bucketUrl,
            metadataSchema: d?.catalog?.metadataSchema,
            catalog: postgresIdentity(catalog),
         };
         return (
            requires(
               {
                  "catalog.postgresConnection.host": catalog.host,
                  "catalog.postgresConnection.databaseName":
                     catalog.databaseName,
               },
               "ducklake",
               "set its catalog's host and databaseName",
            ) ?? { fields }
         );
      }
      case "duckdb": {
         // Any statement can change which data a name reads, and a comment
         // is still text: only a blank setupSQL leaves the identity readable.
         const setupSQL = config.duckdbConnection?.setupSQL;
         if (typeof setupSQL === "string" && setupSQL.trim()) {
            return {
               unread: `whose setupSQL is not read for an extract's identity yet: an extract cannot read a DuckDB connection that has setupSQL, even setupSQL kept only as filler; read the data through the package's built-in duckdb connection, or attach it with attachedDatabases, or extract from another connection`,
            };
         }
         return {
            fields: {
               name: config.name,
               attached: (config.duckdbConnection?.attachedDatabases ?? []).map(
                  attachmentIdentity,
               ),
               // Kept in the shape every DuckDB extract's address hashes.
               setup: [],
            },
         };
      }
      case "publisher": {
         // The remote's dataset, as its connection config names it: the
         // remote's base URL and its environment and connection names (no
         // userinfo, query or token), with no network call at load.
         const remote = remoteOfPublisherUri(
            config.publisherConnection?.connectionUri,
         );
         return remote
            ? { fields: remote }
            : {
                 missing: [
                    "connectionUri (…/environments/<environment>/connections/<connection>)",
                 ],
              };
      }
      default: {
         // A type this map does not know: its whole configuration, as the
         // API would show it (no secret field), less what changes on any
         // edit, every URL stripped of its credentials.
         const type = String(config.type);
         if (!warned.has(type)) {
            warned.add(type);
            logger.warn(
               "An extract reads a connection type with no dataset identity of its own; its whole non-secret configuration names the extract's table",
               { code: "M_UNKNOWN_BACKEND", connectionType: type },
            );
         }
         return {
            fields: urlsWithoutCredentials(
               Object.fromEntries(
                  Object.entries(toPublicConnection(config)).filter(
                     ([key]) => !NOT_IDENTITY.has(key),
                  ),
               ),
            ),
         };
      }
   }
}

/**
 * The identity of connection `name` (configured as `config`) for an
 * extract's physical name: its type and its dataset-locating fields, or what
 * it lacks to have one. Holds no credential and no principal.
 */
export function connectionIdentityOf(
   name: string,
   config: ApiConnection | undefined,
): ConnectionIdentity {
   if (!config) return { identity: JSON.stringify(["unconfigured", name]) };
   const located = locatingFields(config);
   if ("missing" in located) return { missing: located.missing };
   if ("unread" in located) return { unread: located.unread };
   if ("unsupported" in located) return { unsupported: located.unsupported };
   return {
      identity: JSON.stringify([config.type ?? "unknown", located.fields]),
   };
}
