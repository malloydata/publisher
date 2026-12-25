// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which names DuckDB reads as a file or a URL rather than a table. */

/**
 * Whether `path` carries a URL scheme (`s3://`, `gs://`, `az://`, ...): an
 * object store's prefix rather than a local path.
 */
export function hasUrlScheme(path: string): boolean {
   return /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(path);
}

const FILE_EXTENSION =
   /\.(parquet|csv|tsv|json|jsonl|ndjson|xlsx|txt|gz|zst|arrow|avro)$/i;
/** A glob's characters. */
const GLOB_CHARS = /[*?[\]{}]/;

/** Whether one name names a file or a URL. */
export function nameIsFile(name: string): boolean {
   return (
      hasUrlScheme(name) ||
      /[\\/]/.test(name) ||
      GLOB_CHARS.test(name) ||
      FILE_EXTENSION.test(name)
   );
}

/**
 * Whether a DuckDB `.table()` path names a file (or a URL) rather than a
 * table: the path as written, any part of it, or its parts joined with dots
 * unquoted, as DuckDB's replacement scan joins `"x"."csv"` into `x.csv`.
 */
export function namesFile(tablePath: string): boolean {
   if (nameIsFile(tablePath)) return true;
   const parts = tableParts(tablePath);
   return parts.some(nameIsFile) || nameIsFile(parts.join("."));
}

/** A table path's parts, unquoted: `db.schema.t` → [db, schema, t]. */
function tableParts(path: string): string[] {
   const parts = path.match(/"(?:[^"]|"")*"|[^.]+/g) ?? [path];
   return parts.map((p) =>
      p.startsWith('"') ? p.slice(1, -1).replace(/""/g, '"') : p.trim(),
   );
}

/** Whether `handle`, a `.table()` path quoted or not, names a table and not a file. */
export function isTableHandle(handle: string): boolean {
   return !namesFile(handle.replace(/^'(.*)'$/, "$1"));
}
