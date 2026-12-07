// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tables Publisher stores on a managed DuckLake connection, and the
 * reads outside its serving path that may not name them.
 *
 * A database-tier build on a managed connection writes its table where the
 * connection reads it (managed_build.ts): `main` or a `readableSchemas`
 * entry. Read by name, past the model that stores it, such a copy answers
 * without its source's gate, and keeps rows its base has since deleted
 * until its next rebuild. So the connection's raw SQL, its table listing and
 * table reads, and another package's `.table()` or `.sql()` never reach one.
 * Publisher's own reads (the served copy, the bind's column read, a build,
 * a drop, a reclaim) run their own SQL and are not held to this.
 *
 * A stored table is known by either of its two halves of ownership
 * (table_ownership.ts): its ownership mark, read from the catalog, or a run
 * record of the environment that names it on this connection, with the
 * staging and backup copies a build writes beside it. Each read fails when
 * it cannot answer: an unread catalog or run store is never "none stored".
 * A reader may keep the set while the catalog's snapshot
 * ({@link catalogSnapshot}) stands: a build, drop or reclaim of a table
 * commits a new one, and a run records a table only beside writing it.
 *
 * Time travel (`AT (VERSION => n)`) is not held to this: a snapshot from
 * before a stored table's mark and records were gone, or from before a base
 * table's rows were deleted, stays readable until it expires.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { runInternalSQL } from "../../duckdb_lockdown";
import { tablePathParts } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import { entryDestination } from "../domain/physical_table";
import { backupSuffix, stagingSuffix } from "./build_table_names";
import { namesReadIn } from "./managed_build";
import { reclaimableEntries } from "./reclaimer";
import { packageOwner, parseOwnedTableComment } from "./table_mark_sql";

/**
 * Each stored table on one managed connection, `schema.table` lower case,
 * with every owner (`<environment>/<package>`) its evidence names.
 */
export type StoredTables = ReadonlyMap<string, ReadonlySet<string>>;

const literal = (value: string) => `'${value.replace(/'/g, "''")}'`;

/**
 * `path`, a table name a build recorded, as `schema.table` (lower case) in
 * managed connection `alias`'s catalog, read as the build placed it: a bare
 * name is `main`'s, `<alias>.t` is `main`'s, `<alias>.s.t` is `s`'s.
 * Undefined for a name in another catalog or one that does not parse.
 */
function placedIn(path: string, alias: string): string | undefined {
   const parts = tablePathParts(path, STORAGE_DIALECT)?.map((p) =>
      p.toLowerCase(),
   );
   const catalog = alias.toLowerCase();
   if (!parts || parts.length === 0 || parts.length > 3) return undefined;
   if (parts.length === 1) return `main.${parts[0]}`;
   if (parts.length === 2) {
      return `${parts[0] === catalog ? "main" : parts[0]}.${parts[1]}`;
   }
   return parts[0] === catalog ? `${parts[1]}.${parts[2]}` : undefined;
}

/**
 * The id of managed connection `connectionName`'s current catalog snapshot,
 * read on `connection`; throws when it cannot be read.
 */
export async function catalogSnapshot(
   connection: Pick<MalloyConnection, "runSQL">,
   connectionName: string,
): Promise<string> {
   const quoted = `"${connectionName.replace(/"/g, '""')}"`;
   const { rows } = await runInternalSQL(
      connection,
      `SELECT id FROM ${quoted}.current_snapshot()`,
   );
   const id = (rows as Record<string, unknown>[])[0]?.id;
   if (id === undefined || id === null) {
      throw new Error(`no current snapshot of ${connectionName}`);
   }
   return String(id);
}

/**
 * The stored tables on managed connection `connectionName`: each table of
 * its catalog whose comment is an ownership mark, read on `connection` (the
 * connection itself), and each table a run in `runs` (the environment's)
 * records there. Throws when the catalog cannot be read.
 */
export async function managedStoredTables(args: {
   connection: Pick<MalloyConnection, "runSQL">;
   connectionName: string;
   environmentName: string;
   runs: readonly Materialization[];
}): Promise<StoredTables> {
   const stored = new Map<string, Set<string>>();
   const add = (key: string | undefined, owner: string) => {
      if (key === undefined) return;
      const owners = stored.get(key) ?? new Set<string>();
      owners.add(owner);
      stored.set(key, owners);
   };
   const { rows } = await runInternalSQL(
      args.connection,
      "SELECT lower(schema_name) AS s, lower(table_name) AS t, comment " +
         "FROM duckdb_tables() " +
         `WHERE lower(database_name) = ${literal(args.connectionName.toLowerCase())} ` +
         "AND comment IS NOT NULL",
   );
   for (const row of rows as Record<string, unknown>[]) {
      const owner = parseOwnedTableComment(row.comment);
      if (owner !== undefined) add(`${String(row.s)}.${String(row.t)}`, owner);
   }
   for (const run of args.runs) {
      const owner = packageOwner(args.environmentName, run.packageName);
      for (const entry of reclaimableEntries(run)) {
         if (entryDestination(entry) || !entry.physicalTableName) continue;
         if (
            entry.connectionName &&
            entry.connectionName !== args.connectionName
         ) {
            continue;
         }
         const name = entry.physicalTableName;
         for (const copy of [
            name,
            `${name}${stagingSuffix(entry.sourceEntityId)}`,
            `${name}${backupSuffix(entry.sourceEntityId)}`,
         ]) {
            add(placedIn(copy, args.connectionName), owner);
         }
      }
   }
   return stored;
}

/** What {@link storedTableNamedIn} answers for SQL it cannot read as SELECT statements. */
export const UNREADABLE_SQL = "SQL it cannot read as a SELECT";

/**
 * The first table `sql` names on managed connection `alias` that is one of
 * `stored`, as `schema.table`, and not `owner`'s alone (with no `owner`,
 * any); undefined when it names none. A name a CTE gives counts as a table,
 * which only refuses more. SQL DuckDB's parser does not read as SELECT
 * statements is refused.
 */
export async function storedTableNamedIn(
   sql: string,
   alias: string,
   stored: StoredTables,
   owner?: string,
): Promise<string | undefined> {
   if (stored.size === 0) return undefined;
   const names = await namesReadIn(sql, alias);
   if (!names) return UNREADABLE_SQL;
   for (const [schema, table] of names) {
      const key = `${schema}.${table}`;
      const owners = stored.get(key);
      if (!owners) continue;
      if (owner !== undefined && owners.size === 1 && owners.has(owner)) {
         continue;
      }
      return `'${key}'`;
   }
   return undefined;
}

/** The author- or caller-facing message for a read of a stored table on managed connection `connection`. */
export function storedTableMessage(
   what: string,
   connection: string,
   refused: string,
): string {
   return (
      `${what} on managed connection '${connection}' names ${refused}, a ` +
      `table Publisher stores for a model, which it may not: a stored table ` +
      `is read only through the model that stores it.`
   );
}
