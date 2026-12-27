// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The catalog names a DuckDB instance keeps for itself: its own catalogs
 * (`memory`, the in-memory primary every Publisher instance opens, `system`
 * and `temp`), its default schema (`main`), and the schemas Publisher reads
 * unqualified on shared instances (`information_schema`, `pg_catalog`).
 * Compared without regard to case, because DuckDB resolves catalogs that way.
 * A database attached under one of them is never usable, and the attach can
 * damage a shared instance, so none is ever attached.
 */
export const RESERVED_DUCKDB_CATALOG_NAMES: readonly string[] = Object.freeze([
   "main",
   "memory",
   "system",
   "temp",
   "information_schema",
   "pg_catalog",
]);

/** Whether `name` is one of {@link RESERVED_DUCKDB_CATALOG_NAMES}, in any case. */
export function isReservedDuckDBCatalogName(name: string): boolean {
   return RESERVED_DUCKDB_CATALOG_NAMES.includes(name.toLowerCase());
}

/**
 * Why `name` cannot be a DuckDB catalog alias, or undefined when it can. `what`
 * names the field the way the caller's message does (`attachedDatabases[0].name
 * on connection "x"`).
 */
export function reservedCatalogNameRefusal(
   name: unknown,
   what: string,
): string | undefined {
   if (typeof name !== "string" || !isReservedDuckDBCatalogName(name)) {
      return undefined;
   }
   return (
      `${what} is invalid: "${name}" is a catalog name DuckDB reserves ` +
      `(${RESERVED_DUCKDB_CATALOG_NAMES.join(", ")}, in any letter case). ` +
      `Choose a different name.`
   );
}

/**
 * Throws before an ATTACH under `alias` when the alias is reserved. API
 * validation refuses these names first; this is the last check at each attach
 * site, so no name that slipped past it (a config file that predates it)
 * reaches DuckDB.
 */
export function assertAttachableCatalogName(alias: string): void {
   const refusal = reservedCatalogNameRefusal(alias, "The attach name");
   if (refusal !== undefined) throw new Error(refusal);
}
