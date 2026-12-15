// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DuckDB quoting for domain/'s SQL builders, which may not import
 * quoting.ts: an identifier always double-quoted, a string single-quoted,
 * each quote doubled. Pure.
 */

// MALLOY-GAP(unfiled): Dialect.sqlQuoteIdentifier that domain/ can reach without naming a dialect

import { QUOTE_DOUBLED, stringLiteral } from "./sql_literal";

/** `name` as a DuckDB identifier. */
export function duckdbIdent(name: string): string {
   return `"${name.replace(/"/g, '""')}"`;
}

/** `value` as a DuckDB string literal (a backslash is never an escape). */
export const duckdbString = (value: string): string =>
   stringLiteral(value, QUOTE_DOUBLED);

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
