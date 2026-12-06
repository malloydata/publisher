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
 * connection with any `setupSQL` has no identity.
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
import { toPublicConnection } from "../connection_public_view";
import { snowflakeSettingName } from "./snowflake_table_path";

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
                 snowflakeSettingName(a.snowflakeConnection.database),
                 snowflakeSettingName(a.snowflakeConnection.schema),
              ],
           }
         : {}),
      // An Azure URL is host, container and path; its SAS is the query.
      ...(url ? { azure: withoutCredentials(url) } : {}),
   };
}

/**
 * The statements of DuckDB `setupSQL` that decide which database a fully
 * named table is: each `ATTACH` (its target, credentials dropped, and the
 * alias it attaches under) and each `USE`, in order. Read by statement, not
 * by value: a `CREATE SECRET` and its key never enter it.
 */
export function setupSqlDatasets(
   setupSQL: string | undefined,
   localRoot?: string,
): { datasets: string[]; unread: string[] } {
   if (!setupSQL) return { datasets: [], unread: [] };
   const out: string[] = [];
   const unread: string[] = [];
   for (const raw of splitStatements(setupSQL)) {
      const statement = raw.trim();
      // A setting can change which file a name reads (`file_search_path`,
      // `home_directory`): only those known not to are read past; any other
      // leaves the connection with no identity, never its raw value.
      const setting =
         /^(?:set|reset)\s+(?:(?:global|session|local)\s+)?([\w.]+)|^pragma\s+([\w.]+)/i.exec(
            statement,
         );
      if (setting) {
         const name = (setting[1] ?? setting[2] ?? "").toLowerCase();
         if (!DATA_NEUTRAL_SETTINGS.has(name)) unread.push(name);
         continue;
      }
      const attach =
         /^attach\s+(?:database\s+)?(?:if\s+not\s+exists\s+)?(?:'((?:[^']|'')*)'|"((?:[^"]|"")*)"|(\S+))(?:\s+as\s+("?[\w$]+"?))?/i.exec(
            statement,
         );
      if (attach) {
         const target = (attach[1] ?? attach[2] ?? attach[3] ?? "").replace(
            /''/g,
            "'",
         );
         out.push(
            `attach ${localPath(withoutCredentials(target), localRoot)} as ${(attach[4] ?? "").toLowerCase()}`,
         );
         continue;
      }
      const use = /^use\s+([\w$."]+)/i.exec(statement);
      if (use) out.push(`use ${use[1].toLowerCase()}`);
   }
   return { datasets: out, unread };
}

/**
 * Settings that change how a session runs, never which file or table a name
 * reads. A strict allowlist: any other `SET` in a DuckDB connection's
 * `setupSQL` leaves it with no identity.
 */
const DATA_NEUTRAL_SETTINGS: ReadonlySet<string> = new Set([
   "threads",
   "worker_threads",
   "memory_limit",
   "max_memory",
   "temp_directory",
   "max_temp_directory_size",
   "preserve_insertion_order",
   "enable_progress_bar",
   "enable_progress_bar_print",
   "enable_object_cache",
   "http_retries",
   "http_timeout",
]);

/**
 * A local path as every replica names it: relative to the environment's
 * root (`localRoot`) when under it, so the identity does not carry the host's
 * own directory layout. A URL, or a path outside the root, is kept.
 */
function localPath(target: string, localRoot: string | undefined): string {
   if (!localRoot || /^[a-z][a-z0-9+.-]*:\/\//i.test(target)) return target;
   const root = localRoot.replace(/[\\/]+$/, "");
   const normalized = target.replace(/\\/g, "/");
   const rootNormalized = root.replace(/\\/g, "/");
   return normalized === rootNormalized ||
      normalized.startsWith(`${rootNormalized}/`)
      ? `<root>${normalized.slice(rootNormalized.length)}`
      : target;
}

/** `sql` split on `;` outside quotes and comments. */
function splitStatements(sql: string): string[] {
   const out: string[] = [];
   let current = "";
   let quote: string | undefined;
   for (let i = 0; i < sql.length; i++) {
      const ch = sql[i];
      if (quote) {
         current += ch;
         if (ch === quote) quote = undefined;
         continue;
      }
      if (ch === "'" || ch === '"') {
         quote = ch;
         current += ch;
         continue;
      }
      if (ch === "-" && sql[i + 1] === "-") {
         while (i < sql.length && sql[i] !== "\n") i++;
         continue;
      }
      if (ch === ";") {
         out.push(current);
         current = "";
         continue;
      }
      current += ch;
   }
   if (current.trim() !== "") out.push(current);
   return out;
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
            database: snowflakeSettingName(s?.database),
            schema: snowflakeSettingName(s?.schema),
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
            server: t?.server,
            port: t?.port,
            catalog: t?.catalog,
            schema: t?.schema,
         };
         return (
            requires(
               { server: t?.server, catalog: t?.catalog },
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
         const fields = {
            host: d?.host,
            catalog: d?.defaultCatalog,
            schema: d?.defaultSchema,
         };
         return (
            requires({ host: d?.host }, "databricks", "set its host") ?? {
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

/** {@link connectionIdentityOf}'s identity; throws when the connection has none. */
export function extractConnectionIdentity(
   name: string,
   config: ApiConnection | undefined,
): string {
   const found = connectionIdentityOf(name, config);
   if ("missing" in found) {
      throw new Error(`${name} lacks ${found.missing.join(", ")}`);
   }
   if ("unread" in found) throw new Error(`${name}, ${found.unread}`);
   if ("unsupported" in found) throw new Error(`${name}: ${found.unsupported}`);
   return found.identity;
}
