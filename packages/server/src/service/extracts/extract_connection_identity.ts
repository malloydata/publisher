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
 * | duckdb     | its name; each attachment's target, from its config and from every `ATTACH` in its `setupSQL` (credentials dropped); and the database a `USE` selects |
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
 * what a query costs, never which rows it reads; and, but for DuckDB's
 * `ATTACH` and `USE`, `setupSQL`, which can carry a secret
 * (`CREATE SECRET … KEY_ID …`) and sets session state, not which dataset a
 * fully named table is.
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
import {
   contextDependentCharIn,
   duckdbStatements,
   setupSqlParts,
   type Token,
} from "../duckdb_lockdown";

type ApiConnection = components["schemas"]["Connection"];

/**
 * A connection's identity; or the fields it lacks to have one; or what in a
 * DuckDB connection's `setupSQL` keeps it from having one; or, for a kind no
 * configuration gives one (MotherDuck), why it cannot be an origin.
 */
export type ConnectionIdentity =
   | { identity: string }
   | { missing: string[] }
   | { unread: string[] }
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

/**
 * The statements of DuckDB `setupSQL` that decide which database a fully
 * named table is: each `ATTACH` (its target, credentials dropped, and the
 * alias it attaches under) and each `USE`, in order. Read by statement, not
 * by value: a `CREATE SECRET` and its key never enter it.
 *
 * Statements are read as DuckDB runs them: split where Malloy splits
 * `setupSQL`, then by the lexer the DuckDB lockdown reads SQL with, and each
 * classified by its first word. Comments and strings never start one.
 *
 * `unread` says, one message each, what leaves the connection with no
 * identity: a character DuckDB reads as whitespace in one place and as part
 * of a word in another (then nothing else is read), a setting that may
 * change what a name reads, an `ATTACH` or `USE` it cannot read, or any
 * other statement (a `CREATE` other than a secret's, `CALL`…), which may
 * change what a name reads in a way identity cannot see. `INSTALL` and
 * `LOAD` of an extension by name and `CREATE SECRET` are read past: they
 * decide how data is reached, never which, and a secret's contents are a
 * credential, which never enters the address.
 */
export function setupSqlDatasets(
   setupSQL: string | undefined,
   localRoot?: string,
): { datasets: string[]; unread: string[] } {
   if (!setupSQL) return { datasets: [], unread: [] };
   const odd = contextDependentCharIn(setupSQL);
   if (odd !== undefined) {
      const code = odd
         .charCodeAt(0)
         .toString(16)
         .toUpperCase()
         .padStart(4, "0");
      return {
         datasets: [],
         unread: [
            `setupSQL holds U+${code}, which DuckDB reads as whitespace in some places and not in others`,
         ],
      };
   }
   const datasets: string[] = [];
   const unread: string[] = [];
   for (const part of setupSqlParts(setupSQL)) {
      for (const tokens of duckdbStatements(part)) {
         const read = readStatement(tokens, part, localRoot);
         if ("dataset" in read) datasets.push(read.dataset);
         if ("unread" in read) unread.push(read.unread);
      }
   }
   return { datasets, unread };
}

/** Words that may stand between `ATTACH` and its target. */
const ATTACH_MODIFIERS = new Set([
   "database",
   "or",
   "replace",
   "if",
   "not",
   "exists",
]);

/** One statement of `sql` (its tokens), read for identity. */
function readStatement(
   tokens: Token[],
   sql: string,
   localRoot: string | undefined,
): { dataset: string } | { unread: string } | Record<string, never> {
   const word = (i: number) =>
      tokens[i]?.kind === "word" ? tokens[i].value : undefined;
   const verb = word(0) ?? "";
   const cannot = {
      unread: verb
         ? `setupSQL runs ${verb.toUpperCase()}, which an extract's identity cannot read`
         : "setupSQL runs a statement an extract's identity cannot read",
   };
   switch (verb) {
      case "set":
      case "reset":
      case "pragma": {
         // A setting can change which file a name reads (`file_search_path`,
         // `home_directory`): only those known not to are read past; any
         // other leaves the connection with no identity, never its raw value.
         let i = 1;
         if (verb !== "pragma" && SET_SCOPES.has(word(i) ?? "")) i++;
         const name = dottedName(tokens, i);
         if (!name) return cannot;
         return DATA_NEUTRAL_SETTINGS.has(name.name)
            ? {}
            : { unread: `setupSQL without ${verb.toUpperCase()} ${name.name}` };
      }
      case "attach": {
         let i = 1;
         while (ATTACH_MODIFIERS.has(word(i) ?? "")) i++;
         const target = literalText(tokens[i], sql);
         if (target === undefined) return cannot;
         i++;
         let alias = "";
         if (word(i) === "as") {
            if (word(i + 1) === undefined) return cannot;
            alias = word(i + 1)!;
            i += 2;
         }
         if (i < tokens.length && !isPunct(tokens[i], "(")) return cannot;
         return {
            dataset: `attach ${localPath(withoutCredentials(target), localRoot)} as ${alias}`,
         };
      }
      case "use": {
         const name = dottedName(tokens, 1);
         if (!name || name.end !== tokens.length) return cannot;
         return { dataset: `use ${name.name}` };
      }
      case "install":
      case "load": {
         // An extension by its name; `INSTALL` from a named repository.
         const named = tokens[1]?.kind === "word";
         const rest =
            tokens.length === 2 ||
            (verb === "install" &&
               word(2) === "from" &&
               word(3) !== undefined &&
               tokens.length === 4);
         return named && rest ? {} : cannot;
      }
      case "create":
         return isCreateSecret(tokens) ? {} : cannot;
      default:
         return cannot;
   }
}

/**
 * Whether `tokens` are a `CREATE [OR REPLACE] [PERSISTENT | TEMPORARY]
 * SECRET [IF NOT EXISTS] [name] [IN storage] (…)` and nothing after, the
 * only form DuckDB accepts.
 */
function isCreateSecret(tokens: Token[]): boolean {
   const word = (i: number) =>
      tokens[i]?.kind === "word" ? tokens[i].value : undefined;
   let i = 1;
   if (word(i) === "or" && word(i + 1) === "replace") i += 2;
   if (word(i) === "persistent" || word(i) === "temporary") i++;
   if (word(i) !== "secret") return false;
   i++;
   if (word(i) === "if" && word(i + 1) === "not" && word(i + 2) === "exists") {
      i += 3;
   }
   if (word(i) !== undefined && word(i) !== "in") i++;
   if (word(i) === "in" && word(i + 1) !== undefined) i += 2;
   if (!isPunct(tokens[i], "(")) return false;
   let depth = 0;
   for (let k = i; k < tokens.length; k++) {
      if (isPunct(tokens[k], "(")) depth++;
      if (isPunct(tokens[k], ")")) depth--;
      if (depth === 0) return k === tokens.length - 1;
   }
   return false;
}

function isPunct(token: Token | undefined, value: string): boolean {
   return token?.kind === "punct" && token.value === value;
}

/** `SET`'s scope words, before the setting's name. */
const SET_SCOPES = new Set(["global", "session", "local"]);

/** The name `a.b.c` starting at token `i`, lower case, and the index past it. */
function dottedName(
   tokens: Token[],
   i: number,
): { name: string; end: number } | undefined {
   if (tokens[i]?.kind !== "word") return undefined;
   const parts = [tokens[i].value];
   let end = i + 1;
   while (isPunct(tokens[end], ".") && tokens[end + 1]?.kind === "word") {
      parts.push(tokens[end + 1].value);
      end += 2;
   }
   return { name: parts.join("."), end };
}

/** The text of a string literal or quoted name, as written; undefined for any other token. */
function literalText(
   token: Token | undefined,
   sql: string,
): string | undefined {
   if (token?.kind === "string") return token.value;
   if (token?.kind === "word" && sql[token.start] === '"') {
      return sql.slice(token.start + 1, token.end - 1).replace(/""/g, '"');
   }
   return undefined;
}

/**
 * Settings that change how a session runs, never which file or table a name
 * reads. A strict allowlist: any other `SET`, `RESET` or `PRAGMA` in a
 * DuckDB connection's `setupSQL` leaves it with no identity.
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
   localRoot: string | undefined,
):
   | { fields: unknown }
   | { missing: string[] }
   | { unread: string[] }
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
         const b = config.bigqueryConnection;
         // The data project; never the billing project or location, as
         // Credible's fingerprinter.
         const project =
            b?.defaultProjectId ?? keyProject(b?.serviceAccountKeyJson);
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
         const fields = {
            account: s?.account,
            database: s?.database,
            schema: s?.schema,
         };
         return (
            requires(
               { account: s?.account, database: s?.database },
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
         const fields = {
            server: s?.server,
            ...(s?.instanceName
               ? { instance: s.instanceName }
               : { port: s?.port }),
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
         const setup = setupSqlDatasets(
            config.duckdbConnection?.setupSQL,
            localRoot,
         );
         if (setup.unread.length > 0) {
            return { unread: setup.unread };
         }
         return {
            fields: {
               name: config.name,
               attached: (config.duckdbConnection?.attachedDatabases ?? []).map(
                  attachmentIdentity,
               ),
               setup: setup.datasets,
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
   /** The environment's root, which local paths are named relative to. */
   localRoot?: string,
): ConnectionIdentity {
   if (!config) return { identity: JSON.stringify(["unconfigured", name]) };
   const located = locatingFields(config, localRoot);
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
   localRoot?: string,
): string {
   const found = connectionIdentityOf(name, config, localRoot);
   if ("missing" in found) {
      throw new Error(`${name} lacks ${found.missing.join(", ")}`);
   }
   if ("unread" in found)
      throw new Error(`${name}: ${found.unread.join("; ")}`);
   if ("unsupported" in found) throw new Error(`${name}: ${found.unsupported}`);
   return found.identity;
}
