// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DuckDB quoting for domain/'s SQL builders, which may not import
 * quoting.ts: an identifier and a string as Malloy's DuckDB dialect writes
 * each. Pure.
 */

import { getDialect } from "@malloydata/malloy";

/** `name` as a DuckDB identifier ({@link getDialect}'s `sqlQuoteIdentifier`). */
export function duckdbIdent(name: string): string {
   return getDialect("duckdb").sqlQuoteIdentifier(name);
}

/** `value` as a DuckDB string literal ({@link getDialect}'s `sqlLiteralString`). */
export function duckdbString(value: string): string {
   return getDialect("duckdb").sqlLiteralString(value);
}

/**
 * The statement that sets the commit message of the DuckLake transaction it
 * runs in, on catalog `catalog` (an attach alias): `author`, a free-text
 * `message`, and `extraInfo`, which a reader parses (left NULL when omitted).
 */
export function commitMessageSql(
   catalog: string,
   author: string,
   message: string,
   extraInfo?: string,
): string {
   const extra =
      extraInfo === undefined
         ? ""
         : `, extra_info => ${duckdbString(extraInfo)}`;
   return `CALL ${duckdbIdent(catalog)}.set_commit_message(${duckdbString(author)}, ${duckdbString(message)}${extra})`;
}
