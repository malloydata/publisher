// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The shape of one connection type's entry in the registry (`index.ts`): what
 * Publisher knows about a connection by its configured type (`postgres`,
 * `ducklake`, ...), as opposed to what Malloy's dialect for it can do
 * (`materialization/domain/dialect.ts`, keyed by Malloy's `dialectName`).
 *
 * The two keys differ: `duckdb`, `motherduck` and `ducklake` share the
 * dialect `duckdb`, and Redshift connects under the `postgres` type. A branch
 * keyed on the connection type reads this registry; one keyed on the dialect
 * reads the capability table. Neither is derived from the other at a branch.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import type { ConnectionOrigin } from "../../../config";
import {
   CAPABILITIES,
   type DialectName,
} from "../../materialization/domain/dialect";
import type { CATALOG_CONNECTION_TYPE } from "../../materialization/domain/same_catalog_build";
import type { PASSTHROUGH_SOURCE_TYPES } from "../../materialization/domain/source_connection_type";
import type { openProxy } from "../proxy";

/** A connection's configured type, as the API spells it. */
export type ConnectionType = NonNullable<
   components["schemas"]["Connection"]["type"]
>;

/** A connection type's static attributes, as the API reports them. */
type ConnectionAttributes = components["schemas"]["ConnectionAttributes"];

/** A connection type that has a dialect of its own. */
export type DialectedConnectionType = Exclude<ConnectionType, "publisher">;

/**
 * Malloy's dialect for each connection type that has one; a `publisher`
 * proxy has none of its own (its dialect is the remote's). Data the
 * registry's entries report ({@link attributesOf}) and the connection
 * modules the registry imports read (`connection_type.ts`), so it is stated
 * once, here, beside the entry's shape.
 */
export const CONNECTION_TYPE_DIALECTS: Readonly<
   Record<DialectedConnectionType, DialectName>
> = Object.freeze({
   bigquery: "standardsql",
   databricks: "databricks",
   duckdb: "duckdb",
   ducklake: "duckdb",
   motherduck: "duckdb",
   mysql: "mysql",
   postgres: "postgres",
   snowflake: "snowflake",
   sqlserver: "sqlserver",
   trino: "trino",
});

/**
 * Connection type `type`'s attributes: its dialect
 * ({@link CONNECTION_TYPE_DIALECTS}), and whether it can hold a table, that
 * dialect's row's (`canPersist`, the inverse of `DialectFacts.readOnly`).
 */
export function attributesOf(
   type: DialectedConnectionType,
   own: { isPool: boolean; canStream: boolean },
): Readonly<ConnectionAttributes> {
   const dialectName = CONNECTION_TYPE_DIALECTS[type];
   return Object.freeze({
      dialectName,
      isPool: own.isPool,
      canPersist: !CAPABILITIES[dialectName].readOnly,
      canStream: own.canStream,
   });
}

/** A connection as the API carries it. */
export type ApiConnection = components["schemas"]["Connection"];

/** A schema a connection lists, as the API carries it. */
export type ApiSchema = components["schemas"]["Schema"];

/** A table a connection lists, as the API carries it. */
export type ApiTable = components["schemas"]["Table"];

/** A connection past assembly's name check. */
export type NamedConnection = ApiConnection & { name: string };

/** The Malloy core connection entry a connection assembles into. */
export type CoreConnectionEntry = {
   is: string;
   [key: string]: unknown;
};

/** A database a DuckDB connection attaches, as the API carries it. */
export type AttachedDatabase = components["schemas"]["AttachedDatabase"];

/**
 * How a database of this type is attached to a DuckDB connection
 * (`duckdbConnection.attachedDatabases[]`, whose `type` names it).
 */
interface AttachedDatabaseDialect {
   /**
    * Attach `attachedDb` read-only under its name, creating any secret it
    * reads its credentials from before the ATTACH.
    */
   attach(
      connection: DuckDBConnection,
      attachedDb: AttachedDatabase,
   ): Promise<void>;
   /** A connection test's probe of the database attached under `name`. */
   test(connection: DuckDBConnection, name: string): Promise<void>;
   /**
    * The secret an attach under `name` creates, as the DROP SECRET that
    * detaches it names it; absent when the attach leaves none behind.
    */
   secretName?(name: string): string;
}

/**
 * A source warehouse type that exposes a native DuckDB query-passthrough:
 * one of materialization's `PASSTHROUGH_SOURCE_TYPES`, whose registry entry
 * must carry a {@link PassthroughDialect} ({@link ConnectionDialect}).
 */
export type FederatedSourceType = (typeof PASSTHROUGH_SOURCE_TYPES)[number];

/**
 * The result of federating a source connection onto a build session: the
 * `handle` a passthrough table function needs to reach it —
 *  - bigquery: the source's attachment (`bigquery_query('<alias>', '<sql>')`),
 *  - snowflake: the created secret name (`snowflake_query('<sql>', '<secret>')`),
 *  - postgres: the ATTACH alias (`postgres_query('<alias>', '<sql>')`), a
 *    fresh reserved name per federation, never the connection's name,
 *  - mysql: likewise its ATTACH alias (`mysql_query('<alias>', '<sql>')`).
 */
export interface FederatedHandle {
   handle: string;
   sourceType: FederatedSourceType;
   /**
    * An internal name the federation attached the source under, set when the
    * handle is one: never shown to a user, so a message that echoes it is
    * rewritten to the connection's name.
    */
   privateAlias?: string;
   /**
    * Releases what the federation holds outside the DuckDB session (the SSH
    * tunnel of a proxied Postgres source, and a Postgres source's session
    * reservation in the session broker), which disposing the session does
    * not close. The build session calls this in its `finally`.
    */
   close?: () => Promise<void>;
}

/**
 * The source connection's configuration needed to federate it onto a build
 * session. `name` is the connection's name: the base of a BigQuery or Snowflake
 * secret's identifier, and what messages name. A Postgres source is attached
 * under an alias of its own, never this name (federatedSourceAlias). The
 * type-specific config carries the credentials.
 */
export interface FederationConfig {
   name: string;
   bigqueryConnection?: components["schemas"]["BigqueryConnection"];
   snowflakeConnection?: components["schemas"]["SnowflakeConnection"];
   postgresConnection?: components["schemas"]["PostgresConnection"];
   mysqlConnection?: components["schemas"]["MysqlConnection"];
   /**
    * The connection's proxy. A build must tunnel a proxied Postgres source as
    * the query path does, or the passthrough dials the database host the
    * bastion exists to keep unreachable.
    */
   proxy?: components["schemas"]["ConnectionProxy"];
   /** The connection's own pool sizes: its build's attach reserves from its `build` pool. */
   poolSizes?: { query?: number; build?: number };
}

/** What a federation is handed by its caller. */
export interface FederationDeps {
   /** Injection seam for tests: how a proxied federation opens its tunnel. */
   openProxy?: typeof openProxy;
   /**
    * Whether a retry of a failed build could succeed (`classifyBuildError`),
    * handed in because this module may not import the build's.
    */
   classifyBuildError?: (error: unknown) => boolean | undefined;
}

/**
 * How a build reads a source of this type through its warehouse's native
 * query-passthrough, so the warehouse computes the rows.
 */
interface PassthroughDialect {
   /**
    * Establish the source's credentials on a build-scoped DuckDB session
    * (federateSourceForPassthrough).
    */
   federate(
      connection: DuckDBConnection,
      config: FederationConfig,
      deps: FederationDeps,
   ): Promise<FederatedHandle>;
   /**
    * `innerSQL` as the passthrough call that runs it through `handle`, as
    * {@link federate} returned it (wrapPassthrough).
    */
   wrap(handle: string, innerSQL: string): string;
}

/** How a storage destination's catalog is attached to a session. */
export interface DestinationAttachMode {
   /**
    * `true` is the live user-facing path; `false` the build variant, used
    * only on a transient build session so a materialization can write.
    */
   readOnly: boolean;
   /**
    * For a caller that only looks: when the catalog is found absent, attach
    * nothing and return `false`.
    */
   skipIfAbsent?: boolean;
   /**
    * Who authored the config, which the S3 credential-chain policy turns on:
    * the operator's own storage destinations and catalogs pass
    * `"storage-destination"`; an environment connection is author-supplied.
    */
   origin?: ConnectionOrigin;
   /**
    * A catalog served as its own tables (the connection's `managed`). Attached
    * read-only, its storage secret reaches only the files of `main` and of the
    * config's `readableSchemas`.
    */
   managed?: boolean;
   /**
    * For a managed connection: the schemas its environment's storage
    * destinations over the same catalog write extracts into, which its
    * storage secret reaches beside `main` and `readableSchemas`.
    */
   extractSchemas?: string[];
   /**
    * First-attach settings, which DuckLake fixes in the catalog when it creates
    * it and ignores on a catalog that already exists. Only a catalog create
    * (the admin API's POST /catalogs) sets them.
    */
   encrypted?: boolean;
   dataInliningRowLimit?: number;
   /**
    * Called once the ATTACH statement itself has succeeded, before the setup
    * after it (the storage secret among it), so a caller can tell a failed
    * ATTACH from a failure that followed one.
    */
   onAttached?: () => void;
}

/**
 * How a connection of this type is attached to a DuckDB session as a catalog
 * a build writes into and a serve reads from (a storage destination, or the
 * connection's own catalog).
 */
export interface DestinationDialect {
   /**
    * Attach `connection`'s catalog under `name`, its credentials set up before
    * the ATTACH and its storage secret scoped after it. Returns `false` only
    * when `mode.skipIfAbsent` found no catalog, and `true` otherwise.
    */
   attach(
      session: DuckDBConnection,
      name: string,
      connection: ApiConnection,
      mode: DestinationAttachMode,
   ): Promise<boolean>;
   /**
    * Why `connection`, of this type, reaches the tables of `destination`, of
    * this type too, or undefined when the comparison finds no overlap
    * (destination_overlap.ts). `sameCatalog` is whether it names the same
    * catalog, so the destination's schema names are the connection's own.
    */
   overlap(
      connection: ApiConnection,
      destination: ApiConnection,
   ): { reason: string; sameCatalog: boolean } | undefined;
   /**
    * The settings a build session that writes into this catalog runs with,
    * set after the catalog is attached and its schema checked.
    */
   readonly buildSettings: readonly string[];
}

/**
 * The environment's retirement of a deleted connection's local DuckDB file,
 * by the method that runs it (connection_service.ts): the file moves aside at
 * the delete, and is removed once its generation is released.
 */
type FileCleanup = "retireDuckDBConnectionFile";

/** How one connection type lists its schemas and the tables in one schema. */
export interface Introspector {
   /**
    * Whether a connection of this type reads its tables on another server
    * (the `publisher` type, whose remote Publisher reads and quotes a table
    * path itself), so a table read hands it the path as given rather than
    * quoted for its dialect. Absent on a direct connection.
    */
   readonly forwardsTableReads?: true;
   schemas(
      connection: ApiConnection,
      malloyConnection: Connection,
   ): Promise<ApiSchema[]>;
   tables(
      connection: ApiConnection,
      schemaName: string,
      malloyConnection: Connection,
      tableNames?: string[],
   ): Promise<ApiTable[]>;
   /**
    * Whether {@link tables} puts a catalog or database in front of
    * `schemaName` in each table's `resource` (`<catalog>.<schema>.<table>`).
    * Absent: it never does, and writes `<schema>.<table>`.
    */
   listedPathHasCatalog?(
      connection: ApiConnection,
      schemaName: string,
   ): boolean;
   /**
    * A table's stats, answered by another server: the `publisher` type
    * forwards the connection resource's `stats` route to its remote
    * connection. Absent on a direct connection, which Publisher's own
    * catalog reads answer (`materialization/run/table_metadata_read.ts`).
    */
   tableStats?(
      connection: ApiConnection,
      schemaName: string,
      tablePath: string,
      /** Aborts the forward, besides its own introspection timeout. */
      signal?: AbortSignal,
   ): Promise<ApiTableStats>;
   /**
    * A table's columns with their native types and collations, answered by
    * another server: the `publisher` type reads its remote's table with
    * `include=collations`. Absent on a direct connection.
    */
   tableCollations?(
      connection: ApiConnection,
      schemaName: string,
      tablePath: string,
   ): Promise<ForwardedCollations>;
}

/** A table's stats, as the API carries it. */
export type ApiTableStats = components["schemas"]["TableStats"];

/**
 * What a table route's relation is, as a table read with
 * `include=collations` reports it in `relationKind`. On BigQuery `table`
 * covers a base table, a snapshot and a clone, whose columns carry their own
 * collations, and `foreign_table` is an external table; `relation` is a
 * kind the catalog names but this list does not.
 */
export type RelationKind = NonNullable<ApiTable["relationKind"]>;

/**
 * Every {@link RelationKind}, as the API document's enum names them: a
 * record total over the enum, so a value the document adds or drops does
 * not compile until it is listed here.
 */
export const RELATION_KINDS = Object.keys({
   table: true,
   partitioned_table: true,
   materialized_view: true,
   view: true,
   foreign_table: true,
   index: true,
   partitioned_index: true,
   sequence: true,
   toast_table: true,
   composite_type: true,
   relation: true,
} satisfies Record<RelationKind, true>) as readonly RelationKind[];

/**
 * A relation kind in words, for a message: `materialized view`, `TOAST
 * table`. On BigQuery (Malloy dialect `standardsql`) a `foreign_table` is an
 * external table, the name BigQuery gives it.
 */
export function relationKindWords(
   kind: RelationKind,
   dialect?: string,
): string {
   if (kind === "toast_table") return "TOAST table";
   if (kind === "foreign_table" && dialect === "standardsql") {
      return "external table";
   }
   return kind.replace(/_/g, " ");
}

/**
 * Where a BigQuery table read with `include=collations` read its collations,
 * in `collationRead`: `information_schema`, the dataset's
 * `INFORMATION_SCHEMA`, which a build reads too; `table_metadata`, the
 * table's own metadata (BigQuery's `tables.get`), which a build does not
 * read.
 */
export type CollationRead = NonNullable<ApiTable["collationRead"]>;

/** Every {@link CollationRead}, total over the API document's enum. */
export const COLLATION_READS = Object.keys({
   information_schema: true,
   table_metadata: true,
} satisfies Record<CollationRead, true>) as readonly CollationRead[];

/**
 * The collation fields a table read with `include=collations` carries, as a
 * proxy relays them from its remote (`method: "host"`).
 */
export interface ForwardedCollations {
   method: "host";
   asOf: string;
   /** What the remote read the relation as; absent when it did not read it. */
   relationKind?: RelationKind;
   /** BigQuery: where the remote read the collations. */
   collationRead?: CollationRead;
   columns?: {
      name: string;
      nativeType: string;
      collation?: string | null;
      storedAsDouble?: boolean;
   }[];
   defaultCollation?: string | null;
   collationUnsupported?: string;
}

/**
 * `collationUnsupported` for a BigQuery table with more field paths than its
 * read takes. It holds until the table changes.
 */
export const TOO_MANY_FIELD_PATHS =
   "The table has too many fields to read their collations";

/**
 * `collationUnsupported` for a proxy's relayed answer whose column list it
 * cut, or which held a column it could not relay. It holds until the table
 * changes.
 */
export const RELAYED_COLUMNS_CUT =
   "The remote's column list was too long, or held a column that could not be relayed";

/**
 * `key` is required on an entry for a type in `In`, absent on one outside it,
 * and optional on an entry whose type is not narrowed: a registry entry
 * carries what materialization's domain says its type has, or does not
 * compile.
 */
type Carried<T, In, K extends string, V> = [T] extends [In]
   ? { readonly [P in K]: V }
   : [T] extends [Exclude<ConnectionType, In>]
     ? { readonly [P in K]?: never }
     : { readonly [P in K]?: V };

/**
 * One connection type's entry in the registry. A passthrough is carried by
 * exactly the {@link FederatedSourceType}s and a destination by exactly the
 * catalog type (`CATALOG_CONNECTION_TYPE`), both checked by type.
 */
export type ConnectionDialect<T extends ConnectionType = ConnectionType> =
   ConnectionEntry & { readonly type: T } & Carried<
         T,
         FederatedSourceType,
         "passthrough",
         PassthroughDialect
      > &
      Carried<
         T,
         typeof CATALOG_CONNECTION_TYPE,
         "destination",
         DestinationDialect
      >;

/** What every connection type's entry carries. */
interface ConnectionEntry {
   /**
    * What the API reports for a connection of this type before it is opened:
    * its Malloy dialect, whether it pools, persists and streams. Undefined
    * for a type whose attributes are only known once it resolves
    * (`publisher`, which names another server's connection).
    */
   readonly attributes: Readonly<ConnectionAttributes> | undefined;
   /**
    * The type's own shape checks, run at config load after the checks every
    * connection gets (connection_config.ts, validateConnectionShape). Absent
    * for a type with none of its own (postgres, mysql).
    */
   readonly validateShape?: (
      connection: ApiConnection,
      origin: ConnectionOrigin,
   ) => void;
   /**
    * The Malloy core connection entry a connection of this type assembles
    * into; `environmentPath` resolves a relative file a DuckDB-family
    * connection names.
    */
   readonly coreEntry: (
      connection: NamedConnection,
      environmentPath: string,
   ) => CoreConnectionEntry;
   /**
    * How a connection of this type lists its schemas and their tables
    * (db_utils.ts, getSchemasForConnection and listTablesForSchema).
    */
   readonly introspector: Introspector;
   /**
    * Whether a connection of this type runs on a locked-down DuckDB instance
    * (duckdb_lockdown.ts), so caller SQL on it runs only as a single SELECT.
    */
   readonly lockedDown?: true;
   /**
    * Whether a connection of this type derives a `<name>.duckdb` file from its
    * name, so a name unsafe as a file name is refused.
    */
   readonly fileNamed?: true;
   /** How a deleted connection's local file is released; absent when none. */
   readonly fileCleanup?: FileCleanup;
   /** How a database of this type is attached; absent when it cannot be. */
   readonly attached?: AttachedDatabaseDialect;
}
