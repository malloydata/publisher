// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The database-tier build of a source on a connection configured `managed`
 * (a DuckLake catalog): its build runs on a build-scoped session that
 * attaches the connection's own catalog READ-WRITE under the connection's
 * name ({@link withManagedBuildSession}), since the serve connection's attach
 * is read-only. The table lands where the connection reads it: a bare name
 * in the catalog's `main`, a qualified one in its schema, which must be one
 * the connection reads (`main` or a `readableSchemas` entry), so the table is
 * served by the ordinary database binding.
 *
 * The session writes with the catalog and storage credentials of the one
 * storage destination over the same catalog, when there is one
 * ({@link managedWriteConnection}): a host may give the connection a
 * read-only catalog role for serving and keep the writing role for the
 * destination. Only the credentials are the destination's; where the table
 * lands is decided as above, never by the destination's schema.
 *
 * Only Malloy-generated SQL runs there: the eligibility gate refuses a source
 * on a managed connection that carries author SQL
 * (`assertManagedBuildRunsMalloySql`). The session's attach reaches the whole
 * catalog, while the connection reads only its scope, so a build whose SQL
 * reads a view, a schema the connection does not read, or a table holding a
 * file outside the connection's storage scope is refused
 * ({@link refuseOutOfScopeReads}).
 *
 * Effects: SQL on the catalog through the build's own session.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type { components } from "../../../api";
import {
   BadRequestError,
   ConnectionNotFoundError,
   MaterializationEligibilityError,
   ServerConfigurationError,
} from "../../../errors";
import { managedSearchPathSql } from "../../connections/types/ducklake";
import {
   managedCatalogRefusal,
   modelTextOutOfScope,
   renameCatalog,
} from "../../connections/managed_catalog_scope";
import { runInternalSQL } from "../../duckdb/duckdb_lockdown";
import { duckdbLiteral, quoteIdentifier, TablePath } from "../../core/quoting";
import { fileOutsideScope } from "../../connections/same_catalog_tables";
import { judgeSQL } from "../../duckdb/single_select";
import { STORAGE_DIALECT } from "../domain/dialect";
import { isSameCatalog, onSameCatalog } from "../domain/same_catalog_build";
import {
   type IsolatedSessionConnection,
   withDestinationSession,
} from "./materialization_build_session";

type ApiConnection = components["schemas"]["Connection"];

/** Whether `connection` is a DuckLake connection configured `managed`. */
export function isManagedCatalog(connection: ApiConnection | undefined) {
   return connection?.managed === true && connection.type === "ducklake";
}

/** The schemas a managed connection reads, lower case: `main` and its `readableSchemas`. */
function readableSchemasOf(connection: ApiConnection): Set<string> {
   return new Set([
      "main",
      ...(connection.ducklakeConnection?.readableSchemas ?? []).map((s) =>
         s.toLowerCase(),
      ),
   ]);
}

/** A table a statement names outside what a managed connection may write. */
export class OutsideManagedSchemasError extends BadRequestError {}

/**
 * Whether `physicalTableName` is in managed connection `connection`'s catalog
 * and one of the schemas a build may write there ({@link readableSchemasOf}).
 * `<alias>.t` is the catalog's `main`, as DuckDB resolves it (and as
 * managed_catalog_scope.ts reads it); DuckDB refuses it as ambiguous should
 * the catalog hold a schema of the catalog's name.
 */
function inManagedSchemas(
   connection: ApiConnection,
   physicalTableName: string,
): boolean {
   const name = (connection.name ?? "").toLowerCase();
   const parts = (
      TablePath.parts(physicalTableName, STORAGE_DIALECT) ?? []
   ).map((part) => part.toLowerCase());
   if (parts.length === 0 || parts.length > 3) return false;
   if (parts.length === 3 && parts[0] !== name) return false;
   const named = parts.length >= 2 ? parts[parts.length - 2] : "main";
   return readableSchemasOf(connection).has(
      parts.length === 2 && named === name ? "main" : named,
   );
}

/** A DuckLake config's data path as {@link isSameCatalog} compares it: no trailing slash, empty when unstated. */
function dataPathOf(connection: ApiConnection): string {
   return (connection.ducklakeConnection?.storage?.bucketUrl ?? "").replace(
      /\/+$/,
      "",
   );
}

/**
 * The config managed connection `connection`'s tables are written with
 * (its builds, drops and ownership marks): its own, with the catalog and
 * storage credentials of the storage destination over the same catalog
 * ({@link isSameCatalog}) when exactly one is, else when exactly one of
 * them also states the connection's data path (an unstated one on both
 * counts). The rest of the config is the connection's: its name, its
 * `readableSchemas`, its data path (stated, or the catalog's recorded one
 * when it states none), and never the destination's data path or
 * `destinationSchema`. With no destination over the catalog,
 * the connection's own config.
 *
 * @throws {MaterializationEligibilityError} `managed_build_destination_ambiguous`
 *    when more than one destination is over the catalog and none is singled
 *    out: the message names them.
 */
export function managedWriteConnection(
   connection: ApiConnection,
   destinations: readonly ApiConnection[],
): ApiConnection {
   const over = onSameCatalog(
      connection,
      destinations.filter((d) => !!d.name),
   );
   const exact = over.filter((d) => dataPathOf(d) === dataPathOf(connection));
   const chosen =
      over.length <= 1 ? over[0] : exact.length === 1 ? exact[0] : undefined;
   if (over.length > 1 && !chosen) {
      const names = over.map((d) => `'${d.name}'`).sort();
      throw new MaterializationEligibilityError({
         reason: "managed_build_destination_ambiguous",
         message:
            `managed connection '${connection.name}' is written with the ` +
            `credentials of the storage destination over its catalog, and ` +
            `${names.length} are: ${names.join(", ")}. Keep one storage ` +
            `destination over the catalog, or give each its own data path ` +
            `and state the connection's.`,
      });
   }
   const own = connection.ducklakeConnection;
   const theirs = chosen?.ducklakeConnection;
   if (!own || !theirs) return connection;
   const ownPath = own.storage?.bucketUrl;
   // The connection's data path, never the destination's: with none stated,
   // the attach uses the path the catalog recorded, as it does for the
   // connection itself, so its files land where the catalog's cleanup looks.
   const { bucketUrl: _theirPath, ...credentials } = theirs.storage ?? {};
   return {
      ...connection,
      ducklakeConnection: {
         ...own,
         catalog: {
            ...own.catalog,
            postgresConnection: theirs.catalog.postgresConnection,
         },
         storage: {
            ...credentials,
            ...(ownPath ? { bucketUrl: ownPath } : {}),
         },
      },
   };
}

/**
 * Every config whose secrets a managed connection's write session may hold:
 * the connection's own and each storage destination over its catalog, which
 * {@link managedWriteConnection} may take credentials from. What a failed
 * write records is redacted against all of them. A connection that is not
 * managed holds only its own.
 */
export function managedWriteConfigs(
   connection: ApiConnection,
   destinations: readonly ApiConnection[],
): ApiConnection[] {
   if (!isManagedCatalog(connection)) return [connection];
   return [
      connection,
      ...destinations.filter((d) => isSameCatalog(connection, d)),
   ];
}

/**
 * Refuse source `source` when its connection is managed and the storage
 * destinations over its catalog leave its tables no single set of
 * credentials to be written with ({@link managedWriteConnection}): read from
 * the configuration now, before the build. A connection whose config cannot
 * be read is left to the build.
 *
 * @throws {MaterializationEligibilityError} `managed_build_destination_ambiguous`.
 */
export function assertManagedWriteResolvable(
   environment: {
      getApiConnection(connectionName: string): ApiConnection;
      listStorageDestinations?(): readonly ApiConnection[];
   },
   source: { name: string; connectionName: string },
): void {
   let connection: ApiConnection | undefined;
   try {
      connection = environment.getApiConnection(source.connectionName);
   } catch {
      return;
   }
   if (!isManagedCatalog(connection)) return;
   try {
      managedWriteConnection(
         connection!,
         environment.listStorageDestinations?.() ?? [],
      );
   } catch (err) {
      if (!(err instanceof MaterializationEligibilityError)) throw err;
      throw new MaterializationEligibilityError({
         reason: err.reason,
         message: `'${source.name}' is not built: ${err.message}`,
      });
   }
}

/**
 * Run `fn` on a build-scoped session holding managed connection
 * `connection`'s catalog read-write, attached under its name with its
 * `main` first on the search path, as the serve connection resolves names:
 * the database tier's build of one source's table there. Refuses, before
 * anything is written, a table outside the schemas the connection reads and
 * SQL that reads outside its scope.
 */
export async function withManagedBuildSession<T>(
   args: {
      connection: ApiConnection;
      environmentPath: string;
      sourceName: string;
      physicalTableName: string;
      buildSQL: string;
      /** The connection's storage scope (`managedScopeOf`); absent refuses a read of its tables. */
      managedScope?: () => Promise<readonly string[] | undefined>;
      /** The environment's storage destinations, whose credentials it may write with ({@link managedWriteConnection}). */
      destinations?: readonly ApiConnection[];
      /**
       * The catalog's name on the storage destination's session, when the
       * build SQL was compiled on a package's extract-bound view, which names
       * the catalog so ({@link renameDestinationCatalog}).
       */
      compiledAs?: string;
      signal?: AbortSignal;
   },
   fn: (session: IsolatedSessionConnection, buildSQL: string) => Promise<T>,
): Promise<T> {
   const { connection } = args;
   const name = connection.name ?? "";
   const readable = readableSchemasOf(connection);
   if (!inManagedSchemas(connection, args.physicalTableName)) {
      throw new BadRequestError(
         `Source '${args.sourceName}' cannot be built: its table ` +
            `'${args.physicalTableName}' would be written outside the schemas ` +
            `managed connection '${name}' reads (${[...readable].join(", ")}), ` +
            `so it could not be served. Name a table in one of them, or add ` +
            `its schema to the connection's readableSchemas.`,
      );
   }
   return withManagedWriteSession(
      {
         connection,
         environmentPath: args.environmentPath,
         purpose: "build_managed",
         destinations: args.destinations ?? [],
         build: true,
         ...(args.signal ? { signal: args.signal } : {}),
      },
      async (session) => {
         const buildSQL = await renameDestinationCatalog(
            args.buildSQL,
            args.compiledAs,
            name,
            args.sourceName,
         );
         await refuseOutOfScopeReads(session, buildSQL, {
            alias: name,
            readable,
            sourceName: args.sourceName,
            managedScope: args.managedScope,
         });
         return fn(session, buildSQL);
      },
   );
}

/**
 * `buildSQL` with each table it names in catalog `compiledAs` named in catalog
 * `alias` instead: one catalog, two names. A package's extract-bound view
 * compiles a managed connection's tables at the storage destination's name
 * for its catalog (`<destination>.<schema>.<t>`), its extracts' readers
 * included, but the build runs on a session that attaches the catalog under
 * the connection's own name. Any other reference stays as written, for
 * {@link refuseOutOfScopeReads} to judge. As given when the names match or
 * there is no destination.
 */
export async function renameDestinationCatalog(
   buildSQL: string,
   compiledAs: string | undefined,
   alias: string,
   sourceName: string,
): Promise<string> {
   const moved = await renameCatalog(buildSQL, compiledAs, alias);
   if ("refused" in moved) {
      throw new BadRequestError(
         `Cannot materialize source '${sourceName}' on managed connection ` +
            `'${alias}': its build reads ${moved.refused}, and a build on a ` +
            `managed catalog reads only the base tables the connection itself reads.`,
      );
   }
   return moved.sql;
}

/**
 * Run `fn` on a session holding managed connection `connection`'s catalog
 * READ-WRITE, attached under its name with its `main` first on the search
 * path and current, so a name resolves as on the serve connection, whose
 * attach is read-only. It attaches with the credentials
 * {@link managedWriteConnection} picks from `destinations`. What writes a
 * managed connection's tables runs here: its build
 * ({@link withManagedBuildSession}, `build`), and the drops and ownership
 * marks that follow it ({@link onWritableConnection}).
 */
async function withManagedWriteSession<T>(
   args: {
      connection: ApiConnection;
      environmentPath: string;
      purpose: string;
      destinations: readonly ApiConnection[];
      build?: boolean;
      signal?: AbortSignal;
   },
   fn: (session: IsolatedSessionConnection) => Promise<T>,
): Promise<T> {
   const name = args.connection.name ?? "";
   return withDestinationSession(
      {
         destinationName: name,
         destinationConnection: managedWriteConnection(
            args.connection,
            args.destinations,
         ),
         environmentPath: args.environmentPath,
      },
      {
         purpose: args.purpose,
         attachAs: name,
         ...(args.build ? { build: true } : {}),
         ...(args.signal ? { signal: args.signal } : {}),
      },
      async (session) => {
         await session.runSQL(managedSearchPathSql(name));
         await session.runSQL(
            `USE ${quoteIdentifier(name, STORAGE_DIALECT)}.main`,
         );
         return fn(session);
      },
   );
}

/** What {@link onWritableConnection} reads a connection's config from. */
interface ConnectionConfigs {
   getApiConnection(connectionName: string): ApiConnection;
   getEnvironmentPath(): string;
   /** The storage destinations ({@link managedWriteConnection}). Absent: none. */
   listStorageDestinations?(): readonly ApiConnection[];
}

/**
 * Run `fn` on the connection a statement that writes connection
 * `connectionName`'s tables (a drop, an ownership mark) must run on:
 * `connection` itself, or, for a managed DuckLake connection, whose serve
 * attach is read-only, a session holding its catalog read-write
 * ({@link withManagedWriteSession}), as its build does, and only for a table
 * a build may write there ({@link managedConfigFor}).
 */
export async function onWritableConnection<T>(
   environment: ConnectionConfigs,
   connectionName: string,
   physicalTableName: string,
   connection: MalloyConnection,
   fn: (connection: MalloyConnection) => Promise<T>,
): Promise<T> {
   const config = managedConfigFor(
      environment,
      connectionName,
      physicalTableName,
   );
   if (!config) return fn(connection);
   return withManagedWriteSession(
      {
         connection: config,
         environmentPath: environment.getEnvironmentPath(),
         purpose: "write_managed",
         destinations: environment.listStorageDestinations?.() ?? [],
      },
      (session) => fn(session),
   );
}

/**
 * The config of connection `connectionName` when it is a managed DuckLake
 * catalog, for a statement that reads or writes table `physicalTableName`
 * there; undefined for any other connection.
 *
 * @throws {OutsideManagedSchemasError} when the table is outside the catalog
 * and the schemas a build may write ({@link inManagedSchemas}): Publisher
 * never made it, and it may be the catalog's own metadata.
 */
export function managedConfigFor(
   environment: Pick<ConnectionConfigs, "getApiConnection">,
   connectionName: string,
   physicalTableName: string,
): ApiConnection | undefined {
   let config: ApiConnection | undefined;
   try {
      config = environment.getApiConnection(connectionName);
   } catch (err) {
      // A connection the environment does not configure is a package's own
      // (its DuckDB sandbox), which is never managed. Any other failure is
      // the server's, never a reason to write on the read-only serve attach
      // and answer the caller as if the table were not the package's.
      if (!(err instanceof ConnectionNotFoundError)) {
         throw new ServerConfigurationError(
            `Could not read the configuration of connection ` +
               `'${connectionName}' to choose the session that writes its ` +
               `tables: ${err instanceof Error ? err.message : String(err)}`,
         );
      }
      config = undefined;
   }
   if (!isManagedCatalog(config)) return undefined;
   if (!inManagedSchemas(config!, physicalTableName)) {
      throw new OutsideManagedSchemasError(
         `Table '${physicalTableName}' is outside the schemas managed ` +
            `connection '${connectionName}' reads ` +
            `(${[...readableSchemasOf(config!)].join(", ")}), where no build ` +
            `writes.`,
      );
   }
   return config;
}

/**
 * Each `[schema, table]` (lower case) a reference in DuckDB's parse of
 * `selectSQL` may resolve to in catalog `alias`, whose search path is its
 * `main`: a bare name is `main`'s; `s.t` is schema `s`'s, or `main`'s when
 * `s` is the catalog; `<alias>.s.t` is `s`'s. A name a CTE gives is listed
 * too, which only widens the check. Undefined when DuckDB does not parse it
 * as SELECT statements.
 */
async function namesReadIn(
   selectSQL: string,
   alias: string,
): Promise<[string, string][] | undefined> {
   const parsed = await judgeSQL(selectSQL);
   if (parsed.error || !Array.isArray(parsed.statements)) return undefined;
   const catalog = alias.toLowerCase();
   const names: [string, string][] = [];
   const str = (v: unknown) => (typeof v === "string" ? v.toLowerCase() : "");
   const walk = (node: unknown): void => {
      if (node === null || typeof node !== "object") return;
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      const record = node as Record<string, unknown>;
      if (record.type === "BASE_TABLE") {
         const [c, s, t] = [
            str(record.catalog_name),
            str(record.schema_name),
            str(record.table_name),
         ];
         if (c) {
            if (c === catalog) names.push([s || "main", t]);
         } else if (s) {
            names.push([s, t]);
            if (s === catalog) names.push(["main", t]);
         } else {
            names.push(["main", t]);
         }
      }
      Object.values(record).forEach(walk);
   };
   walk(parsed.statements);
   return names;
}

/**
 * Refuse a build whose SQL reads what its managed connection could not:
 * anything the serve connection's own checks refuse
 * (`managedCatalogRefusal`: another catalog, a replacement scan, a table or
 * catalog function, a schema it does not read; `modelTextOutOfScope`: a
 * table at a version), a view of the catalog, or a
 * base table
 * holding a file outside the connection's storage scope
 * (`fileOutsideScope`). The build's session attaches the catalog with a
 * credential that reaches all of it; a view's body is not held to the
 * connection's scope, and a catalog writer can register any file into a
 * table. SQL it cannot parse, or a catalog it cannot read, is refused.
 */
async function refuseOutOfScopeReads(
   session: DuckDBConnection,
   selectSQL: string,
   params: {
      alias: string;
      readable: ReadonlySet<string>;
      sourceName: string;
      managedScope?: () => Promise<readonly string[] | undefined>;
   },
): Promise<void> {
   const { alias, sourceName } = params;
   const refuse = (why: string) =>
      new BadRequestError(
         `Cannot materialize source '${sourceName}' on managed connection ` +
            `'${alias}': its build ${why}, and a build on a managed catalog ` +
            `reads only the base tables the connection itself reads.`,
      );
   // First what the serve connection holds author and caller SQL to: every
   // reference placed in a schema the connection reads, no other catalog
   // (DuckLake's metadata catalog, DuckDB's own), no replacement scan, table
   // function or catalog function (managed_catalog_scope.ts).
   const refused = await managedCatalogRefusal(
      selectSQL,
      alias,
      params.readable,
   );
   if (refused) throw refuse(`names ${refused}`);
   // Nor any table at a version (`AT (VERSION => n)`, `AT (TIMESTAMP => t)`),
   // which model text on a managed connection never reads: a past snapshot
   // holds rows the table no longer serves. The serve side's own check
   // (`modelTextOutOfScope`); the destination schemas it also refuses are
   // already outside `readable` here.
   const atVersion = await modelTextOutOfScope(selectSQL, alias, new Set());
   if (atVersion) throw refuse(`names ${atVersion}`);
   const names = await namesReadIn(selectSQL, alias);
   if (!names) throw refuse("reads SQL it cannot parse");
   if (names.length === 0) return;
   const run = async (sql: string) =>
      (await runInternalSQL(session, sql)).rows as Record<string, unknown>[];
   let outside: string | undefined;
   try {
      const types = await run(
         "SELECT lower(table_schema) AS s, lower(table_name) AS t, table_type " +
            "FROM information_schema.tables " +
            `WHERE lower(table_catalog) = ${duckdbLiteral(alias.toLowerCase())}`,
      );
      const typeOf = new Map(
         types.map((r) => [`${String(r.s)}.${String(r.t)}`, r.table_type]),
      );
      const read = names.filter(([s, t]) => typeOf.has(`${s}.${t}`));
      if (read.some(([s, t]) => typeOf.get(`${s}.${t}`) !== "BASE TABLE")) {
         throw refuse("reads a view");
      }
      if (read.some(([s]) => !params.readable.has(s))) {
         throw refuse("reads a schema the connection does not read");
      }
      if (read.length === 0) return;
      const [snapshot] = await run(
         `SELECT id FROM ${quoteIdentifier(alias, STORAGE_DIALECT)}.current_snapshot()`,
      );
      const distinct = [...new Map(read.map((r) => [r.join("."), r])).values()];
      const prefixes = await params.managedScope?.();
      if (!prefixes) {
         throw refuse(
            "reads tables while the connection's storage scope is not known (it is not attached)",
         );
      }
      outside = await fileOutsideScope(
         run,
         alias,
         String(snapshot?.id),
         distinct,
         prefixes,
      );
   } catch (error) {
      if (error instanceof BadRequestError) throw error;
      throw refuse(
         "reads tables whose files could not be checked against the connection's storage scope",
      );
   }
   if (outside) throw refuse(`reads ${outside}`);
}
