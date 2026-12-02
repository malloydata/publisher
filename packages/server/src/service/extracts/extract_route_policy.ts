// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The connection routes' policy for a package that declares extracts: its
 * raw-SQL and introspection routes on a connection it binds extracts into
 * never read a declared target's name in `main`.
 *
 * Those routes (`sqlQuery`, `sqlSource`, `sqlTemporaryTable`, the schema and
 * table routes, and the MCP schema search that calls them) run on the
 * environment's connection, which reads the managed database as it is: its
 * `main.orders` is whatever table holds that name there, never the
 * package's extract. Answered under the package's name, that would be the
 * live answer the extract exists to replace.
 *
 * - **Raw SQL is refused** on such a connection at package scope, whatever
 *   it names (`extract-raw-sql`, as a model's `.sql()` and `sql_*` are). The
 *   alternative, running it through the package's bound connection, would
 *   hold it to the bound connection's per-statement check, which admits only
 *   fully qualified names on the destination's session: no caller writes
 *   those, and a name-by-name rewrite of caller SQL is a parser the check
 *   would then depend on. A view, a table function or a file read can reach
 *   a target's rows under another name, so refusing only statements that
 *   name a target would not hold either. The models are the package's
 *   surface for its extracts; the environment-scoped routes stay for the
 *   database as it is, under no package's name.
 * - **A declared target is not a table** of such a connection at package
 *   scope: a listing leaves it out, and a read of its columns, collations or
 *   stats is refused (`extract-target-introspection`). Every other table
 *   reads as before.
 *
 * Pure but for reading the package's declarations.
 */

import {
   ExtractRouteRefusedError,
   ServiceUnavailableError,
} from "../../errors";
import { foldedTablePathParts } from "../quoting";
import { extractBinderOf } from "./extract_binding";

/** A managed connection's dialect (DuckLake's), whose quoting a route's path is parsed with before its connection is read. */
export const MANAGED_DIALECT = "duckdb";

/** The finding a package-scoped raw-SQL route on a bound connection fails with. */
export const EXTRACT_RAW_SQL_ROUTE = "extract-raw-sql";

/** The finding a package-scoped read of a declared target's table fails with. */
export const EXTRACT_TARGET_INTROSPECTION = "extract-target-introspection";

/**
 * The targets the package whose config is `config` binds into `connection`,
 * lower case; empty for a package with no extract binder or none into it.
 */
export async function routeExtractTargets(
   config: object | undefined,
   connection: string,
): Promise<ReadonlySet<string>> {
   const binder = extractBinderOf(config);
   if (!binder) return new Set();
   // Unread declarations are not "none": the route refuses until they read.
   try {
      return await binder.targetsOf(connection);
   } catch (error) {
      throw new ServiceUnavailableError(
         `The package's #(extract) declarations could not be read, so its routes on ${connection} are refused until they can: ${error instanceof Error ? error.message.split("\n")[0] : String(error)}`,
         { cause: error },
      );
   }
}

/** Refuse raw SQL on `connection` at package `packageName`'s scope when it binds extracts there. */
export function assertNoRawSqlOnBoundConnection(
   targets: ReadonlySet<string>,
   connection: string,
   packageName: string,
): void {
   if (targets.size === 0) return;
   throw new ExtractRouteRefusedError(
      "EXTRACT_SQL_REFUSED",
      `${EXTRACT_RAW_SQL_ROUTE}: raw SQL on ${connection} is refused in package ${packageName}, ` +
         `which declares extracts into it (${[...targets]
            .sort()
            .map((t) => `${connection}.${t}`)
            .join(
               ", ",
            )}): an extract is read only through the package's models, ` +
         `and ${connection}'s own tables of those names are not the extract. ` +
         `Query it through a model, or run raw SQL on the environment's ${connection} connection, which reads the database as it is.`,
   );
}

/**
 * Whether `path`, a table path a route reads on managed connection
 * `connection` (already qualified by the route's schema), names a declared
 * target in `main`: its last part is a target's name and its schema is
 * `main` or none. Fails closed: a path that does not parse names one when
 * any part could be a target.
 */
export function namesDeclaredTarget(
   path: string,
   connection: string,
   dialect: string,
   targets: ReadonlySet<string>,
): boolean {
   if (targets.size === 0) return false;
   const parts = foldedTablePathParts(path, dialect)?.map((p) =>
      p.toLowerCase(),
   );
   if (!parts || parts.length === 0) {
      return [...targets].some((t) => path.toLowerCase().includes(t));
   }
   const table = parts[parts.length - 1];
   if (!targets.has(table)) return false;
   const self = connection.toLowerCase();
   const schema =
      parts.length >= 3
         ? parts[parts.length - 2]
         : parts.length === 2 && parts[0] !== self
           ? parts[0]
           : "main";
   return schema === "main";
}

/** Refuse a package-scoped read of `path` when it names a declared target. */
export function assertNotDeclaredTarget(
   path: string,
   connection: string,
   dialect: string,
   targets: ReadonlySet<string>,
   packageName: string,
): void {
   if (!namesDeclaredTarget(path, connection, dialect, targets)) return;
   throw new ExtractRouteRefusedError(
      "EXTRACT_TARGET_REFUSED",
      `${EXTRACT_TARGET_INTROSPECTION}: ${connection} table ${path} is refused in package ${packageName}, ` +
         `which declares it an extract target: the package reads it only from its extract, ` +
         `and the database's own table of that name is not the extract.`,
   );
}

/**
 * `tables`, a listing of schema `schema` on `connection`, less every
 * declared target in `main`.
 */
export function withoutDeclaredTargets<T extends { resource?: string }>(
   tables: readonly T[],
   schema: string,
   connection: string,
   dialect: string,
   targets: ReadonlySet<string>,
): T[] {
   if (targets.size === 0) return [...tables];
   return tables.filter((t) => {
      const resource = t.resource ?? "";
      const parts = foldedTablePathParts(resource, dialect) ?? [resource];
      const qualified = parts.length === 1 ? `${schema}.${resource}` : resource;
      return !namesDeclaredTarget(qualified, connection, dialect, targets);
   });
}
