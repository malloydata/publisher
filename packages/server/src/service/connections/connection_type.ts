// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The configured type of a resolved Malloy connection (`postgres`, `duckdb`,
 * `ducklake`, ...), which the build plan's `storage=` gate reads
 * (materialization/domain/source_connection_type.ts).
 *
 * A Malloy connection carries only its dialect, which does not tell a DuckDB
 * connection from a DuckLake one, so the type is recorded where each
 * connection is resolved: the environment's from its configuration
 * (connection.ts), the package's DuckDB sandbox as `duckdb` (package.ts), and,
 * in the package-load worker, from the metadata the main thread sends.
 *
 * A `publisher` proxy (a connection to another Publisher's connection) is
 * recorded as `publisher`, and also with the type of the connection it
 * proxies ({@link remoteConnectionTypeOf}), which planning against a host
 * reads: the proxy's dialect is the remote's, and does not tell its type.
 */

import {
   decodeDottedTablePath,
   getDialect,
   type Connection,
} from "@malloydata/malloy";
import { assertTestSeam } from "../../test_seam";
import { TablePath } from "../core/quoting";
import {
   CONNECTION_TYPE_DIALECTS,
   type DialectedConnectionType,
} from "./types/types";

/**
 * The connection every package gets of its own: an in-memory DuckDB sandbox,
 * so nothing built in it survives a restart. The name is reserved: a
 * destination or environment connection may not take it.
 */
export const PACKAGE_SANDBOX_CONNECTION = "duckdb";

const recorded = new WeakMap<object, string>();
/** The remote connection type of each `publisher` proxy ({@link remoteConnectionTypeOf}). */
const remoteTypes = new WeakMap<object, string>();
/**
 * Connections configured `managed` (a catalog an orchestrator provisions), with
 * the schemas SQL on each may name (managed_catalog_scope.ts).
 */
const managed = new WeakMap<object, ReadonlySet<string>>();
/**
 * The configuration each connection was resolved from, for the build's
 * catalog identity check (`isSameCatalog`), which a served copy reads to
 * tell a destination and a connection over one catalog.
 */
const configs = new WeakMap<object, object>();
/**
 * The schemas a managed read-only DuckLake view may read besides `main`, as one
 * canonical list: sorted, deduplicated, `main` dropped, undefined when empty. The
 * one place that decides which lists mean the same, so a reordering never
 * reopens the connection, and the attach scopes, and the SQL check allows, what
 * the identity names.
 */
export function normalizeReadableSchemas(
   list?: string[],
): string[] | undefined {
   // A raw request body reaches here before the shape check that answers 400, so anything but a list of names is not one.
   const names = [
      ...new Set(
         Array.isArray(list)
            ? list.filter((name) => typeof name === "string")
            : [],
      ),
   ]
      .filter((name) => name !== "main")
      .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
   return names.length > 0 ? names : undefined;
}

/** The schemas SQL on a managed connection may name: `main` and its normalized readable schemas. */
export function managedSchemas(
   readableSchemas?: string[],
): ReadonlySet<string> {
   return new Set([
      "main",
      ...(normalizeReadableSchemas(readableSchemas) ?? []),
   ]);
}

/**
 * A connection config as an environment holds it: for a managed DuckLake
 * connection, also the schemas its environment's storage destinations over
 * the same catalog write extracts into (destination_overlap.ts,
 * `withExtractSchemas`). Never part of the API.
 */
export interface HeldConnection {
   ducklakeConnection?: { readableSchemas?: string[] };
   extractSchemas?: string[];
}

/**
 * The schemas, besides `main`, a managed connection reads, normalized: its
 * `readableSchemas` and the extract schemas of the destinations over its
 * catalog, which hold Publisher's own tables and are hidden from no reader.
 */
export function managedReadableSchemas(
   connection: HeldConnection,
): string[] | undefined {
   return normalizeReadableSchemas([
      ...(connection.ducklakeConnection?.readableSchemas ?? []),
      ...(connection.extractSchemas ?? []),
   ]);
}

/** The schemas SQL on a managed connection may name: `main` and {@link managedReadableSchemas}. */
export function managedReadSchemas(
   connection: HeldConnection,
): ReadonlySet<string> {
   return managedSchemas(managedReadableSchemas(connection));
}

/** Kept here, not in managed_catalog_scope.ts, which would load DuckDB into the package-load worker. */
export const MAIN_ONLY: ReadonlySet<string> = managedSchemas();

/** Test seam layers: connection name -> the type to record instead. */
const overrides: Map<string, string>[] = [];
/** Test seam layers: connection names to record as `managed`. */
const managedOverrides: Set<string>[] = [];

/**
 * Test seam: record each connection named in `types` as the type it maps to,
 * until the returned restore is called. For component specs that fake a
 * Postgres passthrough over a DuckDB one. Recorded on the main thread, which
 * also answers the package-load worker's connection metadata, so both plan
 * paths see it. Layers stack; the latest wins. Throws outside a test process
 * (`NODE_ENV=test`, which `bun test` sets).
 */
export function recordConnectionsAsForTests(
   types: Record<string, string>,
): () => void {
   // Never in production: a recorded type decides whether a `storage=`
   // source is built, so only a test process may change it.
   assertTestSeam("recordConnectionsAsForTests");
   return pushOverrides(types);
}

/**
 * The conformance harness's door to the same seam
 * (test_helpers/conformance/package_runner.ts), which builds a `storage=`
 * table from the package sandbox by hand and so needs the sandbox recorded as
 * a warehouse type. Not guarded by `NODE_ENV`: the harness also runs as a
 * standalone CLI (scripts/v1-cutover-conformance.ts), and marking that
 * process a test would change what it answers (package_lifecycle.ts throws on
 * an illegal move under `NODE_ENV=test` where production logs it). Only
 * test_helpers/conformance may import it: connection_type.spec.ts fails when
 * anything else names it, src/import_direction.spec.ts when a production
 * module imports test_helpers/, and build.ts when the bundle carries it.
 */
export function recordConnectionsAsForConformanceHarness(
   types: Record<string, string>,
): () => void {
   return pushOverrides(types);
}

function pushOverrides(types: Record<string, string>): () => void {
   const layer = new Map(Object.entries(types));
   overrides.push(layer);
   return () => {
      const at = overrides.indexOf(layer);
      if (at >= 0) overrides.splice(at, 1);
   };
}

/**
 * Test seam: record each connection named in `names` as `managed`, until the
 * returned restore is called. Throws outside a test process, as
 * {@link recordConnectionsAsForTests} does.
 */
export function recordConnectionsManagedForTests(
   names: readonly string[],
): () => void {
   assertTestSeam("recordConnectionsManagedForTests");
   const layer = new Set(names);
   managedOverrides.push(layer);
   return () => {
      const at = managedOverrides.indexOf(layer);
      if (at >= 0) managedOverrides.splice(at, 1);
   };
}

function managedOverrideOf(connection: object): boolean {
   const name = (connection as { name?: unknown }).name;
   return typeof name === "string" && isOverriddenManaged(name);
}

function isOverriddenManaged(name: string): boolean {
   return managedOverrides.some((layer) => layer.has(name));
}

/** Whether the connection `name` is configured `managed`, by its settings alone. */
export function isConfiguredManaged(
   name: string,
   config: { managed?: boolean } | undefined,
): boolean {
   return config?.managed === true || isOverriddenManaged(name);
}

function overrideOf(connection: object): string | undefined {
   const name = (connection as { name?: unknown }).name;
   if (typeof name !== "string") return undefined;
   for (let i = overrides.length - 1; i >= 0; i--) {
      const type = overrides[i].get(name);
      if (type !== undefined) return type;
   }
   return undefined;
}

/**
 * Record `connection`'s configured type, and whether it is configured
 * `managed`, with the schemas SQL on it may name (`managedSchemas`); returns `connection`.
 */
export function recordConnectionType<T extends object>(
   connection: T,
   type: string | undefined,
   options: {
      managed?: boolean;
      schemas?: ReadonlySet<string>;
      /** The configuration it was resolved from ({@link connectionConfigOf}). */
      config?: object;
      /** A proxy's remote connection type ({@link remoteConnectionTypeOf}). */
      remoteType?: string;
   } = {},
): T {
   const recordedType = overrideOf(connection) ?? type;
   if (recordedType) recorded.set(connection, recordedType);
   if (options.remoteType) remoteTypes.set(connection, options.remoteType);
   if (options.config) configs.set(connection, options.config);
   if (options.managed === true || managedOverrideOf(connection)) {
      managed.set(connection, options.schemas ?? MAIN_ONLY);
   }
   return connection;
}

/**
 * The connection type a `publisher` proxy's remote connection reports
 * (`duckdb`, `ducklake`, `postgres`, ...), from the connection data the
 * proxy read from the remote's `getConnection` when it was created; undefined
 * for a connection that holds none, or a remote that named no type. Read once,
 * where the connection is resolved, and recorded with it.
 */
export function proxyRemoteTypeOf(connection: object): string | undefined {
   // db-publisher's PublisherConnection keeps the answer as `connectionData`,
   // a private field with no accessor.
   const data = (connection as { connectionData?: unknown }).connectionData;
   const type =
      data && typeof data === "object"
         ? (data as { type?: unknown }).type
         : undefined;
   return typeof type === "string" && type !== "" ? type : undefined;
}

/**
 * The type of the connection a `publisher` proxy proxies, as recorded where
 * it was resolved; undefined for any other connection. Planning against a
 * host reads it: a proxy's dialect is the remote's, and a dialect does not
 * tell DuckDB from DuckLake.
 */
export function remoteConnectionTypeOf(
   connection: object | null | undefined,
): string | undefined {
   return connection ? remoteTypes.get(connection) : undefined;
}

/**
 * The project a BigQuery connection puts before a table written as a dataset
 * and a table (`dataset.table`), as far as its configuration says it:
 * `defaultProjectId`, else the service account key's `project_id`, which
 * `connections/types/bigquery.ts` hands Malloy as `projectId`; else
 * `billingProjectId`, which Malloy's connection opens its client with and
 * falls back to (`projectId = config.projectId || this.bigQuery.projectId`).
 * An impersonated connection, which has no key, is of the last kind unless it
 * sets `defaultProjectId`.
 *
 * Undefined for any other connection, and for a BigQuery connection that
 * names none of the three: there Malloy takes the project from the credential
 * it finds when it connects, which nothing knows without connecting.
 */
export function bigQueryDefaultProject(
   config: object | null | undefined,
): string | undefined {
   const { type, bigqueryConnection: bigquery } = (config ?? {}) as {
      type?: unknown;
      bigqueryConnection?: {
         defaultProjectId?: unknown;
         serviceAccountKeyJson?: unknown;
         billingProjectId?: unknown;
      } | null;
   };
   if (type !== "bigquery" || !bigquery) return undefined;
   if (isName(bigquery.defaultProjectId)) return bigquery.defaultProjectId;
   const billing = isName(bigquery.billingProjectId)
      ? bigquery.billingProjectId
      : undefined;
   if (typeof bigquery.serviceAccountKeyJson !== "string") return billing;
   try {
      const key = JSON.parse(bigquery.serviceAccountKeyJson) as {
         project_id?: unknown;
      } | null;
      return isName(key?.project_id) ? key.project_id : billing;
   } catch {
      // A key that does not parse opens no connection either.
      return undefined;
   }
}

/**
 * Where Malloy's BigQuery connection reads `path` when it is a dataset and a
 * table with no project: under `project`, quoted where BigQuery needs it, as
 * that connection writes it (`qualifyTablePath`). Undefined for any other
 * path, which is read as written: one part, three parts, or one wholly inside
 * backticks, which is one part.
 */
export function underBigQueryProject(
   project: string,
   path: string,
): string | undefined {
   const dialect = getDialect("standardsql");
   if (bigQuerySegments(path)?.length !== 2) return undefined;
   // No project holds a backtick, and none can be quoted with one in it.
   if (project.includes("`")) return undefined;
   const bare = dialect.tablePathBareIdentRegex.exec(project);
   const written =
      bare && bare[0] === project
         ? project
         : dialect.sqlQuoteIdentifier(project);
   return `${written}.${path}`;
}

function bigQuerySegments(path: string): string[] | undefined {
   const decoded = decodeDottedTablePath(path, {
      quoteChar: "`",
      escapeStyle: "backslash",
      bareIdentRegex: getDialect("standardsql").tablePathBareIdentRegex,
      dialectName: "BigQuery",
   });
   return decoded.ok ? decoded.segments.map(({ value }) => value) : undefined;
}

/** Whether `full` is the table that `path`, a dataset and a table, names in some project. */
export function isInSomeBigQueryProject(full: string, path: string): boolean {
   const [dataset, table, ...more] = bigQuerySegments(path) ?? [];
   const [, ...rest] = bigQuerySegments(full) ?? [];
   return (
      table !== undefined &&
      more.length === 0 &&
      rest.length === 2 &&
      rest[0] === dataset &&
      rest[1] === table
   );
}

/**
 * Where a DuckLake connection reads `path`: in its own catalog, which it attaches under
 * its own name, unless the path names a catalog.
 */
export function inOwnCatalog(connectionName: string, path: string): string {
   const parts = TablePath.parts(path, "duckdb");
   return parts === undefined ||
      parts.length > 2 ||
      (parts.length === 2 && parts[0] === connectionName)
      ? path
      : `${connectionName}.${path}`;
}

const isName = (value: unknown): value is string =>
   typeof value === "string" && value.length > 0;

/** The configuration `connection` was resolved from, when it was recorded. */
export function connectionConfigOf(
   connection: object | null | undefined,
): object | undefined {
   return connection ? configs.get(connection) : undefined;
}

/**
 * The `targetTag` of `connection`'s configuration: a host's own name for the
 * database it points at. Undefined when it has none, or an empty one.
 */
export function targetTagOf(connection: object): string | undefined {
   const tag = (
      connectionConfigOf(connection) as { targetTag?: unknown } | undefined
   )?.targetTag;
   return isName(tag) ? tag : undefined;
}

/** What a config's connections are read from by name, without a lookup. */
interface ByName {
   /** {@link connectionConfigNamed}. */
   config?: (connectionName: string) => object | undefined;
   /** {@link connectionAsConfigured}. */
   asConfigured?: AsConfiguredReader;
}
type AsConfiguredReader = (
   connectionName: string,
) => Promise<Connection | undefined>;

const configsByName = new WeakMap<object, ByName>();

function recordByName(malloyConfig: object, readers: ByName): void {
   configsByName.set(malloyConfig, {
      ...configsByName.get(malloyConfig),
      ...readers,
   });
}

/** Record the configuration of each of `malloyConfig`'s connections, by name. */
export function recordConnectionConfigs(
   malloyConfig: object,
   configOf: (connectionName: string) => object | undefined,
): void {
   recordByName(malloyConfig, { config: configOf });
}

/** `child` (a package's config) answers as `parent` (its environment's). */
export function inheritConnectionConfigs(
   child: object,
   parent: () => object,
): void {
   recordByName(child, {
      config: (name) => connectionConfigNamed(parent(), name),
   });
}

/**
 * The configuration connection `connectionName` of `malloyConfig` is
 * resolved from, when one was recorded: what an error that named no
 * connection object is redacted against (a connection that did not open).
 */
export function connectionConfigNamed(
   malloyConfig: object | undefined,
   connectionName: string,
): object | undefined {
   if (!malloyConfig) return undefined;
   try {
      return configsByName.get(malloyConfig)?.config?.(connectionName);
   } catch {
      return undefined;
   }
}

/** Record how each of `malloyConfig`'s connections is read as configured. */
export function recordConnectionsAsConfigured(
   malloyConfig: object,
   read: AsConfiguredReader,
): void {
   recordByName(malloyConfig, { asConfigured: read });
}

/**
 * Connection `connectionName` of `malloyConfig` as its settings alone
 * describe it: its dialect, digest, recorded type and managed schemas are
 * those a lookup's carry, and nothing was opened, attached or set up to
 * read them. For those facts only: it runs no statement. Undefined when the
 * settings do not hold them all (a `publisher` proxy, whose dialect is its
 * remote's; a package's own sandbox) or none was recorded: look it up.
 */
export async function connectionAsConfigured(
   malloyConfig: object,
   connectionName: string,
): Promise<Connection | undefined> {
   return configsByName.get(malloyConfig)?.asConfigured?.(connectionName);
}

/**
 * The schemas of `connection`, a managed connection, that storage
 * destinations over its catalog write into (`HeldConnection.extractSchemas`),
 * lower case: Publisher's own schemas, which model text reads only through
 * its own package's extract targets. Empty for any other connection.
 */
export function publisherSchemasOf(
   connection: object | null | undefined,
): ReadonlySet<string> {
   const config = connectionConfigOf(connection) as HeldConnection | undefined;
   return new Set(
      (config?.extractSchemas ?? [])
         .filter((s): s is string => typeof s === "string")
         .map((s) => s.toLowerCase()),
   );
}

/** Whether `connection` was recorded as configured `managed`. */
export function isManagedConnection(
   connection: object | null | undefined,
): boolean {
   return !!connection && managed.has(connection);
}

/**
 * The schemas SQL on `connection` may name when it was recorded as `managed`;
 * undefined when it was not.
 */
export function managedSchemasOf(
   connection: object | null | undefined,
): ReadonlySet<string> | undefined {
   return connection ? managed.get(connection) : undefined;
}

/**
 * The names of the resolved connections recorded as `managed`, sorted, for
 * the build plan (`CompiledBuildPlan.managedConnections`).
 */
export function resolveManagedConnections(
   connections: ReadonlyMap<string, object>,
): string[] {
   return [...connections]
      .filter(([, connection]) => managed.has(connection))
      .map(([name]) => name)
      .sort();
}

/**
 * What SQL on a package's extract-bound connection may name
 * (extracts/extract_binding.ts): it runs on a storage destination's session,
 * which reads the whole catalog, so its statements are held to the managed
 * connection's own schemas there and to this package's own extract tables.
 */
export interface BoundCatalogScope {
   /** The destination's catalog name on its session, lower case. */
   catalog: string;
   /** The schemas the managed connection may read, lower case; a table of the extract schema is read as one, whether or not this lists it. */
   schemas: ReadonlySet<string>;
   /** The destination schema extracts are built in, lower case. */
   extractSchema: string;
   /** The package's own extract tables in it, lower case. */
   extracts: ReadonlySet<string>;
   /** The targets that the package declares on the connection, lower case. */
   targets?: ReadonlySet<string>;
   /**
    * The snapshot each extract table may be read at, when its bound
    * generation names one: a read of it must be `AT (VERSION => <that>)`,
    * and no other table may be read at a version at all.
    */
   snapshots?: ReadonlyMap<string, number>;
}

/** Each extract-bound connection's scope ({@link extractScopeOf}). */
const boundScopes = new WeakMap<object, () => BoundCatalogScope | undefined>();
/** Each extract-bound connection's managed connection, whose identity it carries. */
const identities = new WeakMap<object, object>();

/**
 * Record `bound`, a package's extract-bound view of the managed connection
 * `of`, as carrying `of`'s identity: its recorded type, remote type,
 * configuration and managed schemas answer for `bound` too, so every check
 * keyed on a connection's identity (the managed `.table()` scope, the
 * author-SQL refusal, the same-catalog checks) holds inside a package that
 * declares extracts. `scope` is what its statements may name; returns `bound`.
 */
export function recordExtractBoundConnection<T extends object>(
   bound: T,
   of: object,
   scope: () => BoundCatalogScope | undefined,
): T {
   const type = recorded.get(of);
   if (type !== undefined) recorded.set(bound, type);
   const remote = remoteTypes.get(of);
   if (remote !== undefined) remoteTypes.set(bound, remote);
   const config = configs.get(of);
   if (config !== undefined) configs.set(bound, config);
   const schemas = managed.get(of);
   if (schemas !== undefined) managed.set(bound, schemas);
   identities.set(bound, of);
   boundScopes.set(bound, scope);
   return bound;
}

/** What a package's extract-bound connection reads of the session its statements run on. */
export interface ReadsOwnSession {
   /**
    * That DuckDB session's `default_collation`, empty when it sets none:
    * Publisher's own read, which the model's scope does not judge. Rejects
    * when the session cannot be read.
    */
   sessionCollation(): Promise<string>;
}

/**
 * {@link ReadsOwnSession.sessionCollation} of `connection`. Rejects for a
 * connection that is not extract-bound, and for one that has no such read.
 */
export function boundSessionCollation(connection: object): Promise<string> {
   const { sessionCollation } = connection as Partial<ReadsOwnSession>;
   return isExtractBound(connection) && typeof sessionCollation === "function"
      ? sessionCollation.call(connection)
      : Promise.reject(new Error("no read of an extract-bound session"));
}

/**
 * What an extract-bound connection's statements may name; undefined for any
 * other connection, and for one with no destination, which reads through its
 * managed connection, held to that connection's own scope.
 */
export function extractScopeOf(
   connection: object | null | undefined,
): BoundCatalogScope | undefined {
   return connection ? boundScopes.get(connection)?.() : undefined;
}

/**
 * What Publisher's own reads of `connection`'s tables need to know when it is
 * a package's extract-bound view of a managed connection: `catalog`, the
 * storage destination's name for the catalog, which the view's table paths
 * carry. Undefined for any other connection.
 */
export function extractBoundView(
   connection: object,
): { catalog?: string } | undefined {
   if (!isExtractBound(connection)) return undefined;
   const catalog = extractScopeOf(connection)?.catalog;
   return catalog === undefined ? {} : { catalog };
}

/** Whether `connection` is a package's extract-bound view of a managed connection. */
export function isExtractBound(connection: object): boolean {
   return identities.has(connection);
}

/**
 * The connection whose identity `connection` carries: the managed connection
 * of an extract-bound one ({@link recordExtractBoundConnection}), else itself.
 */
export function identityOf(connection: object): object {
   return identities.get(connection) ?? connection;
}

/**
 * The connection Publisher's own catalog reads of a bound table run on: the
 * managed connection of a package's extract-bound one
 * ({@link identityOf}), where a database-tier table on a managed connection
 * is built and read, never the bound view, whose statements are the
 * model's, held to the model's scope, which refuses Publisher's own
 * `DESCRIBE` and collation reads (`catalog_query_failed`). Any other
 * connection is itself.
 */
export async function catalogConnection<C extends object>(
   connection: Promise<C>,
): Promise<C> {
   return identityOf(await connection) as C;
}

/** The type recorded for `connection`, or undefined when none was. */
export function connectionTypeOf(
   connection: object | null | undefined,
): string | undefined {
   return connection ? recorded.get(connection) : undefined;
}

/**
 * The recorded type of each resolved connection, by name, for the build plan
 * (`CompiledBuildPlan.connectionTypes`). A connection with no recorded type is
 * left out.
 */
export function resolveConnectionTypes(
   connections: ReadonlyMap<string, object>,
): Record<string, string> {
   const types: Record<string, string> = {};
   for (const [name, connection] of connections) {
      const type = connectionTypeOf(connection);
      if (type !== undefined) types[name] = type;
   }
   return types;
}

/**
 * The host connection type of each resolved `publisher` proxy, by name
 * ({@link remoteConnectionTypeOf}); a proxy whose host named no type, and
 * every other connection, is left out.
 */
export function resolveRemoteConnectionTypes(
   connections: ReadonlyMap<string, object>,
): Record<string, string> {
   const types: Record<string, string> = {};
   for (const [name, connection] of connections) {
      const type = remoteConnectionTypeOf(connection);
      if (type !== undefined) types[name] = type;
   }
   return types;
}

/** The Malloy dialect name of connection type `type`, or undefined for one with none. */
export function dialectOfConnectionType(type: string): string | undefined {
   return Object.hasOwn(CONNECTION_TYPE_DIALECTS, type)
      ? CONNECTION_TYPE_DIALECTS[type as DialectedConnectionType]
      : undefined;
}
