// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `storedIdentity/1`: a connection's identity as a stored table's address
 * reads it (docs/addressing-design.md §1.1a and §1.3, decision D15).
 * Deterministic and principal-free, derived per connection from that
 * connection's own non-secret configuration, never from the host's
 * environment-wide `fingerprint`.
 *
 * - Each field falls under one class (connection_classes.ts). Only
 *   `identity` and `session` fields are read; `principal`, `cost`,
 *   `metadata` and `secret` ones never are.
 * - A field at its default (`connectionDefaults/1`) is dropped.
 * - A key the `Connection` schema does not define is dropped and logged
 *   once per key (`M_UNKNOWN_CONNECTION_KEY`), never hashed: a new host
 *   field cannot move an address until it is classed.
 * - The values are normalised: object keys sorted, host names lower-cased,
 *   URLs reduced to scheme, host, port and path, a Postgres connection
 *   string to its host, port, database and non-secret parameters, ports as
 *   numbers, warehouse names as the warehouse folds them.
 * - D3: a connection with no identity of its own (BigQuery with no project,
 *   DuckDB or Databricks with `setupSQL`, MotherDuck, one missing the field
 *   that locates its server) is identified by its driver's secret-free
 *   digest, tagged `digest:`. That digest is the caller's
 *   (`driverDigest`; `driverDigestOf` in secret_free_digest.ts reads it),
 *   never the fingerprint.
 *
 * Frozen. The normalisation here is self-contained, so an edit to the
 * extract identity's helpers cannot move a stored address; a change here is
 * a new version and an epoch bump (§2). The golden identities in
 * `tests/goldens/address/stored_identity.json` fail CI on any change.
 *
 * A leaf: it imports only its own module, the API types and
 * node-postgres's own connection-string parser, given no TLS parameter, so
 * it reads no file and no environment. What it needs
 * from above (the logger, the driver's digest) its caller passes in.
 *
 * Computed, not used yet: the address reads it from the flip on.
 */

import type { components } from "../../api";
import { parse as parsePgConnectionString } from "pg-connection-string";
import { canonicalJson } from "./digest";
import {
   CONNECTION_CLASSES,
   type ClassTable,
   type FieldClass,
   HASHED_CLASSES,
   isFieldClass,
   TYPE_CONFIG_FIELD,
   type ClassedConnectionType,
} from "./connection_classes";
import {
   CONNECTION_DEFAULTS,
   CONNECTION_DEFAULTS_VERSION,
} from "./connection_defaults";

type ApiConnection = components["schemas"]["Connection"];

export const STORED_IDENTITY_VERSION = "storedIdentity/1";

/** The prefix of a D3 identity: the driver's secret-free digest follows. */
export const DIGEST_IDENTITY_PREFIX = "digest:";

/**
 * Where a warning goes: the server's logger, passed in by the owner, so this
 * module imports nothing above it.
 */
type WarnPort = (message: string, fields: Record<string, unknown>) => void;

/**
 * The keys a connection carried that the `Connection` schema does not
 * define, each logged once. Its owner keeps one for as long as it reads
 * connections, so a host that sends the key on every load logs it once.
 */
export class UnknownConnectionKeys {
   readonly #logged = new Set<string>();

   constructor(private readonly warn: WarnPort) {}

   /**
    * Log `key` once. `notScalar`: the schema defines it, but its value is an
    * object or an array where the schema has a single value, so it is
    * dropped rather than hashed (it could carry anything, a credential
    * included).
    */
   note(connectionType: string, key: string, notScalar = false): void {
      const seen = `${connectionType} ${key}${notScalar ? " (not scalar)" : ""}`;
      if (this.#logged.has(seen)) return;
      this.#logged.add(seen);
      this.warn(
         notScalar
            ? "A connection field holds an object or array where the Connection schema has a single value; a stored table's address does not read it"
            : "A connection carries a key the Connection schema does not define; a stored table's address does not read it until it is classed",
         {
            code: "M_UNKNOWN_CONNECTION_KEY",
            connectionType,
            key,
            ...(notScalar ? { reason: "not_scalar" } : {}),
         },
      );
   }
}

type StoredIdentityInputs = {
   /**
    * The driver's secret-free digest of the connection
    * (`secretFreeDigest`, else the driver's own digest), read before any
    * host fingerprint is applied to it. Called only for a D3 connection.
    */
   driverDigest: () => string;
   unknownKeys: UnknownConnectionKeys;
};

/** `config`'s stored identity (`storedIdentity/1`). */
export function storedIdentity(
   config: ApiConnection,
   inputs: StoredIdentityInputs,
): string {
   const fields = locatingFields(config, inputs.unknownKeys, (fieldClass) =>
      HASHED_CLASSES.has(fieldClass),
   );
   if (fields === undefined) {
      return `${DIGEST_IDENTITY_PREFIX}${inputs.driverDigest()}`;
   }
   return canonicalJson([
      STORED_IDENTITY_VERSION,
      CONNECTION_DEFAULTS_VERSION,
      fields,
   ]);
}

/** Whether to keep a field, by its class and its path in the `Connection` schema. */
type KeepField = (fieldClass: FieldClass, path: string) => boolean;

/**
 * The fields of `config` that `keep` keeps, normalised, defaults dropped;
 * undefined for a D3 connection, whose settings do not locate its data.
 * `keep` keeps at least the hashed classes.
 */
export function locatingFields(
   config: ApiConnection,
   unknownKeys: UnknownConnectionKeys,
   keep: KeepField,
): Record<string, unknown> | undefined {
   const type = String(config.type ?? "");
   const own = Object.hasOwn(TYPE_CONFIG_FIELD, type)
      ? (TYPE_CONFIG_FIELD as Record<string, string>)[type]
      : undefined;
   // Another type's configuration object configures nothing here.
   const otherTypes = new Set<string>(Object.values(TYPE_CONFIG_FIELD));
   const read: Record<string, unknown> = {};
   for (const [key, value] of Object.entries(config)) {
      if (otherTypes.has(key) && key !== own) continue;
      read[key] = value;
   }
   const fields = keptFields(
      read,
      CONNECTION_CLASSES,
      "",
      type,
      unknownKeys,
      keep,
   );
   return own !== undefined &&
      hasIdentity(type as ClassedConnectionType, config, fields)
      ? (fields ?? {})
      : undefined;
}

/**
 * Whether `fields` (the kept fields of `config`) locate the connection's
 * data: false for the D3 connections.
 */
function hasIdentity(
   type: ClassedConnectionType,
   config: ApiConnection,
   fields: Record<string, unknown> | undefined,
): boolean {
   const own = fields?.[TYPE_CONFIG_FIELD[type]] as
      | Record<string, unknown>
      | undefined;
   const has = (...keys: string[]) => keys.every((k) => own?.[k] !== undefined);
   switch (type) {
      case "postgres":
         return has("host", "databaseName");
      case "bigquery":
         return has("defaultProjectId");
      case "snowflake":
         return has("account");
      case "trino":
         return has("server");
      case "databricks":
         return !hasText(config.databricksConnection?.setupSQL) && has("host");
      case "mysql":
         return has("host");
      case "sqlserver":
         return has("server");
      case "duckdb":
         return !hasText(config.duckdbConnection?.setupSQL);
      case "motherduck":
         // Its database is named per organization, which only its token knows.
         return false;
      case "ducklake": {
         const catalog = (own?.catalog as Record<string, unknown> | undefined)
            ?.postgresConnection as Record<string, unknown> | undefined;
         return (
            catalog?.host !== undefined && catalog?.databaseName !== undefined
         );
      }
      case "publisher":
         return has("connectionUri");
   }
}

function hasText(value: unknown): boolean {
   return typeof value === "string" && value.trim() !== "";
}

/**
 * The fields of `value` under `table` that `keep` keeps, normalised, defaults dropped;
 * undefined when none is left. Logs each key `table` does not define.
 */
function keptFields(
   value: unknown,
   table: ClassTable,
   path: string,
   type: string,
   unknownKeys: UnknownConnectionKeys,
   keep: KeepField,
): Record<string, unknown> | undefined {
   if (!isPlainObject(value)) return undefined;
   const object = rewrite(path, value);
   const out: Record<string, unknown> = {};
   for (const [key, raw] of Object.entries(object)) {
      const at = path === "" ? key : `${path}.${key}`;
      // Own keys only: `constructor` or `toString` is a key the schema does
      // not define, never a field of the table's prototype.
      const field = Object.hasOwn(table, key) ? table[key] : undefined;
      if (field === undefined) {
         unknownKeys.note(type, at);
         continue;
      }
      if (isFieldClass(field)) {
         if (!keep(field, at)) continue;
         if (typeof raw === "object" && raw !== null) {
            unknownKeys.note(type, at, true);
            continue;
         }
         const normalised = normalise(at, raw);
         if (normalised === undefined) continue;
         if (
            Object.hasOwn(CONNECTION_DEFAULTS, at) &&
            CONNECTION_DEFAULTS[at] === normalised
         ) {
            continue;
         }
         out[key] = normalised;
      } else if (Array.isArray(field)) {
         if (!Array.isArray(raw)) continue;
         const elements = raw
            .map((element) =>
               keptFields(
                  element,
                  field[0],
                  `${at}[]`,
                  type,
                  unknownKeys,
                  keep,
               ),
            )
            .filter((element) => element !== undefined);
         if (elements.length > 0) out[key] = elements;
      } else {
         const nested = keptFields(
            raw,
            field as ClassTable,
            at,
            type,
            unknownKeys,
            keep,
         );
         if (nested !== undefined) out[key] = nested;
      }
   }
   return Object.keys(out).length > 0 ? out : undefined;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
   return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The last segment of `path`, an array's `[]` dropped. */
function lastSegment(path: string): string {
   return (path.split(".").pop() ?? "").replace(/\[\]$/, "");
}

/**
 * `object` with the fields one setting spells together read apart: a
 * Postgres connection string's host, port, database and user as those fields, as
 * the driver that opens it resolves them ({@link nodePostgresTarget},
 * {@link libpqTarget}); a Trino server URL's port and user as its own; a
 * BigQuery key's `project_id` as the data project when none is set, and its
 * billing project dropped where it is the data project.
 */
function rewrite(
   path: string,
   object: Record<string, unknown>,
): Record<string, unknown> {
   switch (lastSegment(path)) {
      case "postgresConnection": {
         if (typeof object.connectionString !== "string") return object;
         // A Postgres connection's own is opened by node-postgres; one a
         // DuckDB attach or a DuckLake catalog names, by libpq.
         return path === "postgresConnection"
            ? nodePostgresTarget(object, object.connectionString)
            : libpqTarget(object, object.connectionString);
      }
      case "trinoConnection": {
         if (typeof object.server !== "string") return object;
         const coordinator = trinoCoordinator(object.server, object.port);
         return {
            ...object,
            ...coordinator,
            user: hasText(object.user) ? object.user : urlUser(object.server),
         };
      }
      case "bigqueryConnection": {
         const project = hasText(object.defaultProjectId)
            ? object.defaultProjectId
            : keyProject(object.serviceAccountKeyJson);
         // A billing project is the data project's twin unless it differs:
         // then an unqualified `dataset.table` resolves in it.
         const billing =
            typeof object.billingProjectId === "string" &&
            typeof project === "string" &&
            object.billingProjectId.trim() === project.trim()
               ? undefined
               : object.billingProjectId;
         return {
            ...object,
            defaultProjectId: project,
            billingProjectId: billing,
         };
      }
      default:
         return object;
   }
}

/** `raw`, the value of the hashed field at `path`, normalised; undefined when unset. */
function normalise(path: string, raw: unknown): unknown {
   if (raw === undefined || raw === null) return undefined;
   const segments = path.replace(/\[\]/g, "").split(".");
   const key = segments[segments.length - 1];
   const parent = segments[segments.length - 2] ?? "";
   if (key === "port") return portNumber(raw);
   if (typeof raw !== "string") return raw;
   const text = raw.trim();
   if (text === "") return undefined;
   switch (`${parent}.${key}`) {
      case "postgresConnection.host":
      case "mysqlConnection.host":
      case "sqlserverConnection.server":
         return hostName(text);
      case "postgresConnection.connectionString":
         return text;
      case "snowflakeConnection.account":
         return snowflakeAccountName(text);
      case "snowflakeConnection.database":
      case "snowflakeConnection.schema":
         return snowflakeName(text);
      case "trinoConnection.catalog":
      case "trinoConnection.schema":
         return text.toLowerCase();
      case "databricksConnection.host":
         return databricksHostName(text);
      case "databricksConnection.defaultCatalog":
      case "databricksConnection.defaultSchema":
         return text.replace(/`/g, "").toLowerCase();
      case "s3Connection.endpoint":
      case "azureConnection.sasUrl":
      case "azureConnection.fileUrl":
      case "storage.bucketUrl":
      case "publisherConnection.connectionUri":
         return canonicalUrl(text);
      case "azureConnection.accountName":
         return text.toLowerCase();
      default:
         return text;
   }
}

function portNumber(raw: unknown): number | undefined {
   if (raw === "" || raw === null || raw === undefined) return undefined;
   const n = typeof raw === "number" ? raw : Number(String(raw).trim());
   return Number.isFinite(n) ? n : undefined;
}

function hostName(host: string): string | undefined {
   const name = host.trim().toLowerCase().replace(/\.$/, "");
   return name === "" ? undefined : name;
}

const SCHEME = /^[a-z][a-z0-9+.-]*:\/\//i;
const DEFAULT_PORTS: Readonly<Record<string, string>> = {
   "http:": "80",
   "https:": "443",
};

/**
 * `url` as where it points: scheme and host lower-cased, its default port,
 * userinfo, query and fragment dropped, a trailing slash dropped. Text that
 * is not a URL loses only what looks like userinfo, a query and a fragment.
 */
export function canonicalUrl(url: string): string {
   let u: URL;
   try {
      u = new URL(url);
   } catch {
      return url
         .replace(/[?#].*$/, "")
         .replace(/^([a-z][a-z0-9+.-]*:\/\/)[^/@]*@/i, "$1");
   }
   const port =
      u.port && DEFAULT_PORTS[u.protocol] !== u.port ? `:${u.port}` : "";
   const pathname = u.pathname.replace(/\/+$/, "");
   return `${u.protocol}//${u.hostname.toLowerCase()}${port}${pathname}`;
}

/** The connection-string parameters a stored identity reads; every other one is dropped. */
const POSTGRES_PARAMETERS = new Set([
   // A URI's, which node-postgres does not target: kept, so an edit moves it.
   "hostaddr",
   "dbname",
   "options",
   "search_path",
   "timezone",
   "client_encoding",
   "datestyle",
   "intervalstyle",
]);

const SECRET_OPTION = /pass|secret|token|key/i;

/**
 * `options` without a `-c name=value` whose name reads as a secret's. A
 * backslash-escaped space is part of the value, as the server reads it.
 */
function optionsWithoutSecrets(options: string): string {
   return options
      .replace(
         /(?:-c\s*|--)([\w.-]+)\s*=\s*('[^']*'|(?:\\.|\S)+)/g,
         (whole, name: string) => (SECRET_OPTION.test(name) ? "" : whole),
      )
      .replace(/\s+/g, " ")
      .trim();
}

/** `pairs` the identity reads, sorted, as `name=value` joined by `&`; undefined when none. */
function keptParameters(
   pairs: readonly (readonly [string, unknown])[],
): string | undefined {
   const kept: [string, string][] = [];
   for (const [name, value] of pairs) {
      if (typeof value !== "string" || !POSTGRES_PARAMETERS.has(name)) continue;
      const text =
         name === "options" ? optionsWithoutSecrets(value) : value.trim();
      if (text !== "") kept.push([name, text]);
   }
   if (kept.length === 0) return undefined;
   return kept
      .sort(([a, x], [b, y]) =>
         a < b ? -1 : a > b ? 1 : x < y ? -1 : x > y ? 1 : 0,
      )
      .map(([k, v]) => `${k}=${v}`)
      .join("&");
}

/** `object` with no target, so a connection identifies by its driver's digest. */
function unresolvedTarget(
   object: Record<string, unknown>,
): Record<string, unknown> {
   return {
      ...object,
      host: undefined,
      port: undefined,
      databaseName: undefined,
      connectionString: undefined,
   };
}

/**
 * `uri` without its TLS parameters, none of which locates a database: the
 * parser reads a certificate file a parameter names, and warns of a mode.
 */
function withoutTlsParameters(uri: string): string {
   const at = uri.indexOf("?");
   if (at === -1) return uri;
   const kept = uri
      .slice(at + 1)
      .split("&")
      .filter((pair) => {
         const name = pair.split("=")[0];
         let key = name;
         try {
            key = decodeURIComponent(name);
         } catch {
            // An undecodable name is no TLS parameter's.
         }
         return !/^(ssl|uselibpqcompat$)/.test(key);
      });
   return kept.length === 0
      ? uri.slice(0, at)
      : `${uri.slice(0, at)}?${kept.join("&")}`;
}

/**
 * A Postgres connection's target as node-postgres resolves it: the string
 * parsed by node-postgres's own parser (`pg-connection-string`), its fields
 * over the explicit ones, then node-postgres's defaults (host `localhost`,
 * port 5432; a database it would take from the user is none). Never the
 * host's `PG*` variables, which node-postgres also reads: an identity is the
 * configuration's alone. A string it does not read as a network URI (a
 * keyword/value string, which it reads as a relative URL, or a socket
 * path) has no target.
 */
function nodePostgresTarget(
   object: Record<string, unknown>,
   connectionString: string,
): Record<string, unknown> {
   if (!SCHEME.test(connectionString.trim())) return unresolvedTarget(object);
   let parsed: Record<string, unknown>;
   try {
      parsed = parsePgConnectionString(
         withoutTlsParameters(connectionString),
      ) as Record<string, unknown>;
   } catch {
      return unresolvedTarget(object);
   }
   const merged: Record<string, unknown> = {
      host: object.host,
      port: object.port,
      database: object.databaseName,
      ...parsed,
   };
   // node-postgres's own `val`: a falsy value falls to its default.
   const host = merged.host ? String(merged.host) : "localhost";
   if (host.startsWith("/")) return unresolvedTarget(object);
   return {
      ...object,
      host,
      port: Number.parseInt(String(merged.port || 5432), 10),
      databaseName: merged.database ? String(merged.database) : undefined,
      userName: parsed.user ? String(parsed.user) : object.userName,
      connectionString: keptParameters(Object.entries(parsed)),
   };
}

/**
 * A Postgres connection's target as libpq resolves it: the string's host,
 * port and database over the explicit fields; in a URI, a `host`,
 * `hostaddr`, `port` or `dbname` query parameter over its authority and
 * path; a later keyword over an earlier one.
 */
function libpqTarget(
   object: Record<string, unknown>,
   connectionString: string,
): Record<string, unknown> {
   const target: {
      host?: string;
      port?: string;
      database?: string;
      user?: string;
   } = {};
   const pairs: [string, string][] = [];
   const read = (name: string, value: string) => {
      const text = value.trim() || undefined;
      if (name === "host" || name === "hostaddr") target.host = text;
      else if (name === "port") target.port = text;
      else if (name === "dbname") target.database = text;
      else if (name === "user") target.user = text;
      else pairs.push([name, value]);
   };
   if (SCHEME.test(connectionString.trim())) {
      try {
         const url = new URL(connectionString.trim());
         target.host = url.hostname || undefined;
         target.user = urlUser(connectionString);
         target.port = url.port || undefined;
         target.database =
            decodeURIComponent(url.pathname.replace(/^\//, "")) || undefined;
         for (const [name, value] of url.searchParams) read(name, value);
      } catch {
         return unresolvedTarget(object);
      }
   } else {
      for (const m of connectionString.matchAll(/(\w+)\s*=\s*('[^']*'|\S+)/g)) {
         read(m[1], m[2].replace(/^'|'$/g, ""));
      }
   }
   return {
      ...object,
      host: target.host ?? object.host,
      port: target.port ?? object.port,
      databaseName: target.database ?? object.databaseName,
      userName: target.user ?? object.userName,
      connectionString: keptParameters(pairs),
   };
}

/** The user `url` names before its host, never the password beside it. */
function urlUser(url: string): string | undefined {
   try {
      const { username } = new URL(url.trim());
      return username === "" ? undefined : decodeURIComponent(username);
   } catch {
      return undefined;
   }
}

/** A service account key's `project_id`, never its secret. */
function keyProject(keyJson: unknown): string | undefined {
   if (typeof keyJson !== "string" || keyJson === "") return undefined;
   try {
      const project = (JSON.parse(keyJson) as { project_id?: unknown })
         .project_id;
      return typeof project === "string" && project.trim() !== ""
         ? project.trim()
         : undefined;
   } catch {
      return undefined;
   }
}

/**
 * A Trino server as the coordinator it names: its host lower-cased, with its
 * path when it has one; the port it is dialled on (the URL's, else the
 * `port` setting, else the scheme's default).
 */
function trinoCoordinator(
   server: string,
   port: unknown,
): { server?: string; port?: number } {
   const trimmed = server.trim();
   if (trimmed === "") return { server: undefined };
   let url: URL;
   try {
      url = new URL(trimmed);
   } catch {
      return { server: trimmed.toLowerCase() };
   }
   const setting = portNumber(port);
   const effective = url.port
      ? Number(url.port)
      : (setting ?? (url.protocol === "https:" ? 443 : 80));
   const path = url.pathname.replace(/\/+$/, "");
   return { server: `${url.hostname.toLowerCase()}${path}`, port: effective };
}

/**
 * A Snowflake account as the account it names: lower-cased, its scheme,
 * userinfo, path, `.snowflakecomputing.com` suffix and `.privatelink`
 * dropped.
 */
function snowflakeAccountName(account: string): string | undefined {
   const name = account
      .trim()
      .toLowerCase()
      .replace(/^[a-z][a-z0-9+.-]*:\/\//, "")
      .replace(/^[^/]*@/, "")
      .replace(/[/?#].*$/, "")
      .replace(/\.snowflakecomputing\.com$/, "")
      .replace(/\.privatelink$/, "");
   return name === "" ? undefined : name;
}

/** A Snowflake name as Snowflake resolves it: quoted, exact; unquoted, upper-cased. */
function snowflakeName(name: string): string {
   const quoted = /^"(.*)"$/.exec(name);
   return quoted ? `"${quoted[1]}"` : name.toUpperCase();
}

/** A Databricks workspace host: lower-cased, scheme, userinfo, path and `:443` dropped. */
function databricksHostName(host: string): string | undefined {
   const name = host
      .trim()
      .toLowerCase()
      .replace(/^[a-z][a-z0-9+.-]*:\/\//, "")
      .replace(/^[^/@]*@/, "")
      .replace(/[/?#].*$/, "")
      .replace(/:443$/, "")
      .replace(/\.$/, "");
   return name === "" ? undefined : name;
}
