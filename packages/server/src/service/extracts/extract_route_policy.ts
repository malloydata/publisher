// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The connection routes' policy for a package that declares extracts
 * (docs/extracts.md, "Readers are bound at load"): at package scope, a
 * connection the package extracts into never answers raw SQL, and never
 * shows a declared target in `main` as a table.
 *
 * Those routes (`sqlQuery`, `sqlSource`, `sqlTemporaryTable`, the table
 * listing and the table, collations and stats reads, and the MCP schema
 * search that calls them) run on the environment's connection, which reads
 * the managed database as it is: its `main.orders` is whatever table holds
 * that name there, never the package's extract. Answered under the
 * package's name, that would be the live answer an extract exists to
 * replace.
 *
 * - **Raw SQL is refused** on such a connection at package scope, whatever
 *   it names, and no SQL runs (`extract-raw-sql`, 400 `EXTRACT_SQL_REFUSED`).
 *   Refusing only statements that name a target would not hold: a view, a
 *   table function or a file read reaches a target's rows under another
 *   name. The models are the package's surface for its extracts; the
 *   environment-scoped routes stay for the database as it is.
 * - **A declared target is not a table** of such a connection at package
 *   scope: a listing leaves it out, and a read of its columns, collations or
 *   stats is refused (`extract-target-introspection`, 400
 *   `EXTRACT_TARGET_REFUSED`).
 *
 * Fails closed: declarations that cannot be read refuse both (503), and a
 * path that does not parse is refused when it could name a target.
 *
 * Pure but for reading the package's declarations.
 */

import {
   ExtractSqlRefusedError,
   ExtractTargetRefusedError,
   ServiceUnavailableError,
} from "../../errors";
import { foldedTablePathParts } from "../quoting";
import { extractBinderOf } from "./extract_binding";

/** One identifier as a managed connection's tables are named: anything else is refused. */
const BARE_IDENTIFIER = /^[a-z_][a-z0-9_]*$/;

/** A managed connection's dialect (DuckLake's), whose quoting a route's path is read with. */
export const MANAGED_DIALECT = "duckdb";

/**
 * The targets the package whose config is `config` declares into managed
 * connection `connection`, lower case; empty for a package with no binder or
 * none into it. Throws a 503 when the declarations cannot be read: unread is
 * never "none".
 */
export async function routeExtractTargets(
   config: object | undefined,
   connection: string,
): Promise<ReadonlySet<string>> {
   const binder = extractBinderOf(config);
   if (!binder) return new Set();
   const targets = await binder.targetsOf(connection);
   if (targets === "every") {
      throw new ServiceUnavailableError(
         `The package's #(extract) declarations could not be read, so its routes on ${connection} are refused until they can: reload the package once its models load.`,
      );
   }
   return targets;
}

/**
 * Refuse raw SQL on `connection` at package `packageName`'s scope when the
 * package declares extracts into it (`targets` non-empty).
 */
export function assertNoRawSqlOnBoundConnection(
   targets: ReadonlySet<string>,
   connection: string,
   packageName: string,
): void {
   if (targets.size === 0) return;
   const named = [...targets]
      .sort()
      .map((t) => `${connection}.${t}`)
      .join(", ");
   throw new ExtractSqlRefusedError(
      `extract-raw-sql: raw SQL on ${connection} is refused in package ${packageName}, which declares extracts into it (${named}): ` +
         `an extract is read only through the package's models, and ${connection}'s own tables of those names are not the extract. ` +
         `Query it through a model, or run raw SQL on the environment's ${connection} connection, which reads the database as it is.`,
   );
}

/**
 * Whether `path`, a table path a route reads on managed connection
 * `connection`, names a declared target in `main`, as the contract spells
 * one: `<t>`, `main.<t>`, `<connection>.<t>` and `<connection>.main.<t>`,
 * case-insensitively, a quoted part read as DuckDB reads it (its quotes off,
 * case still ignored), and `<connection>.<t>` even where a readable schema
 * has `<connection>`'s name. A path of more parts whose table is a target is
 * refused when its schema is `main`, whatever its catalog. Fails closed: a
 * path that does not parse, or one with a part that is not a bare identifier
 * once its quotes are off (a space, a comment, a statement's punctuation),
 * is refused whatever it names, since a route reads such a path as written.
 */
export function namesDeclaredTarget(
   path: string,
   connection: string,
   targets: ReadonlySet<string>,
): boolean {
   if (targets.size === 0) return false;
   const parts = foldedTablePathParts(path, MANAGED_DIALECT)?.map((p) =>
      p.toLowerCase(),
   );
   if (
      !parts ||
      parts.length === 0 ||
      !parts.every((p) => BARE_IDENTIFIER.test(p))
   ) {
      return true;
   }
   const table = parts[parts.length - 1];
   if (!targets.has(table)) return false;
   if (parts.length === 1) return true;
   const schema = parts[parts.length - 2];
   if (parts.length === 2) {
      return schema === "main" || schema === connection.toLowerCase();
   }
   return schema === "main";
}

/** Refuse a package-scoped read of `path` when it names a declared target. */
export function assertNotDeclaredTarget(
   path: string,
   connection: string,
   targets: ReadonlySet<string>,
   packageName: string,
): void {
   if (!namesDeclaredTarget(path, connection, targets)) return;
   throw new ExtractTargetRefusedError(
      `extract-target-introspection: ${connection} table ${path} is refused in package ${packageName}, which declares it an extract target: ` +
         `the package reads it only from its extract, and the database's own table of that name is not the extract.`,
   );
}

/**
 * `tables`, a listing of schema `schema` on `connection`, less every
 * declared target in `main`: a bare resource is read under `schema`.
 */
export function withoutDeclaredTargets<T extends { resource?: string }>(
   tables: readonly T[],
   schema: string,
   connection: string,
   targets: ReadonlySet<string>,
): T[] {
   if (targets.size === 0) return [...tables];
   return tables.filter((t) => {
      const resource = t.resource ?? "";
      const parts = foldedTablePathParts(resource, MANAGED_DIALECT);
      const qualified =
         parts && parts.length === 1 ? `${schema}.${resource}` : resource;
      return !namesDeclaredTarget(qualified, connection, targets);
   });
}
