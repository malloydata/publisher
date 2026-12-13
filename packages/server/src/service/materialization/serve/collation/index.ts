// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The collation readers, keyed by how a dialect's string collation is read
 * (its `stringCollation`, `domain/dialect.ts`), so the dialect table alone
 * says which dialect each reads. A dialect with no reader has no readable
 * collation: a comparison of its strings on a stored copy fails closed, and
 * a database table in it compares as its source does.
 */

import { type Capabilities, capabilitiesOf } from "../../domain/dialect";
import { BIGQUERY_COLLATION } from "./bigquery";
import { DUCKDB_COLLATION } from "./duckdb";
import { POSTGRES_COLLATION } from "./postgres";

/** A scope a reader reads: every `stringCollation` but byte-exact. */
type ReadScope = Exclude<
   NonNullable<Capabilities["stringCollation"]>,
   "binary"
>;

/** A dialect's reader, told apart by how it is read (its `scope`). */
type DialectCollationReader =
   | typeof DUCKDB_COLLATION
   | typeof POSTGRES_COLLATION
   | typeof BIGQUERY_COLLATION;

/** Each scope's reader, whose own `scope` is that key. */
const COLLATION_READERS: {
   readonly [S in ReadScope]: DialectCollationReader & { readonly scope: S };
} = Object.freeze({
   instance: DUCKDB_COLLATION,
   column: POSTGRES_COLLATION,
   dataset: BIGQUERY_COLLATION,
});

/** The reader for `dialect`, or undefined when its collation is not read. */
export function collationReaderOf(
   dialect: unknown,
): DialectCollationReader | undefined {
   const scope = capabilitiesOf(dialect).stringCollation;
   return scope === undefined || scope === "binary"
      ? undefined
      : COLLATION_READERS[scope];
}
