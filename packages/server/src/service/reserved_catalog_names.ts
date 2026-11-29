// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The catalog names a DuckDB instance keeps for itself: `memory` (the in-memory
 * primary every Publisher instance opens), `system` and `temp` (its built-in
 * catalogs) and `main` (the default schema, which DuckDB's ATTACH refuses as a
 * name). Compared without regard to case, because DuckDB resolves catalogs that
 * way: in the pinned DuckDB, an alias that differs from one of these only in
 * case either fails, aliases the built-in catalog, makes `main.<table>`
 * ambiguous, or (for `system`) fails with an internal error that invalidates
 * the whole instance. None of them attaches a usable database.
 */
export const RESERVED_DUCKDB_CATALOG_NAMES: readonly string[] = Object.freeze([
   "main",
   "memory",
   "system",
   "temp",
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
 * Throws before an ATTACH under `alias` when the alias is reserved. Config
 * validation refuses these names first; this is the last check at each attach
 * site, so no name that slipped past validation can reach DuckDB, where one of
 * them can invalidate the instance it is attached on.
 */
export function assertAttachableCatalogName(alias: string): void {
   const refusal = reservedCatalogNameRefusal(alias, "The attach name");
   if (refusal !== undefined) throw new Error(refusal);
}
