// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a managed DuckLake connection's `.table()` path lives on a storage
 * destination over the same catalog: the path as the managed connection
 * resolves it (its `main` by default), qualified with the catalog's name on
 * the destination's session. Read by the served copy's same-catalog move
 * and by a package's extract binding, which both read a managed connection's
 * tables through the destination.
 *
 * Pure. Fails closed: a path it cannot place, or a name that is not plain,
 * is undefined, and the caller does not move it.
 */

import { quoteIdentifier } from "../../core/quoting";
import { STORAGE_DIALECT } from "./dialect";

/** A plain SQL identifier, as a managed connection's scope check admits one. */
const PLAIN = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** One managed connection's tables, read through one destination. */
export interface DestinationMove {
   /** The connection the author's text names. */
   connection: string;
   /** The destination's configured name: the catalog's name on its session. */
   destination: string;
   /** The schemas the managed connection may read. */
   schemas: ReadonlySet<string>;
}

/**
 * `path` as the managed connection `connection` resolves it, qualified with
 * the catalog's name on the destination's session: `t`, `main.t`,
 * `<connection>.t` and `<connection>.main.t` are `main`'s; `s.t` and
 * `<connection>.s.t` are schema `s`'s, for a schema `schemas` holds.
 * Undefined for any other path, or one a name of which is not plain.
 * Case-insensitive, as DuckDB resolves names. For a dotted path an author
 * wrote; a path already split into its parts goes to
 * {@link destinationTableParts}.
 */
export function destinationTablePath(
   path: string,
   move: DestinationMove,
): string | undefined {
   return destinationTableParts(path.split("."), move)?.join(".");
}

/**
 * {@link destinationTablePath} undone: `path` at catalog `destination`, as the
 * managed connection `connection`, which attaches that catalog under its own
 * name, reads it. Any other path is as given.
 */
export function managedTablePath(
   path: string,
   {
      connection,
      destination,
   }: Pick<DestinationMove, "connection" | "destination">,
): string {
   const [catalog, ...rest] = path.split(".");
   return rest.length === 2 &&
      rest.every((p) => PLAIN.test(p)) &&
      catalog.toLowerCase() === destination.toLowerCase() &&
      catalog.toLowerCase() !== connection.toLowerCase()
      ? [quoteIdentifier(connection, STORAGE_DIALECT), ...rest].join(".")
      : path;
}

/**
 * {@link destinationTablePath} over a path's parts as the catalog stores them,
 * never joined and split again: a part that is not plain, one holding a `.`
 * among them (`"main.secret"`, one table), has no place, so the result is
 * undefined rather than a different table's name.
 */
export function destinationTableParts(
   parts: readonly string[],
   move: DestinationMove,
): string[] | undefined {
   if (!PLAIN.test(move.destination) || !parts.every((p) => PLAIN.test(p))) {
      return undefined;
   }
   const self = move.connection.toLowerCase();
   const readable = (s: string) => move.schemas.has(s.toLowerCase());
   const at = (schema: string, table: string) => [
      move.destination,
      schema,
      table,
   ];
   if (parts.length === 1) return at("main", parts[0]);
   if (parts.length === 2) {
      const [first, table] = parts;
      // `<connection>.t` is main's, unless a schema of that name makes it ambiguous.
      if (first.toLowerCase() === self) {
         return readable(first) ? undefined : at("main", table);
      }
      return readable(first) ? at(first, table) : undefined;
   }
   if (parts.length === 3) {
      const [catalog, schema, table] = parts;
      return catalog.toLowerCase() === self && readable(schema)
         ? at(schema, table)
         : undefined;
   }
   return undefined;
}
