// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The types of a route's typed keys (`RouteSpec.keyTypes` and
 * `keyTypesByPlacement`, annotation_reader.ts): a leaf, so a route's own key
 * tables (test_keys.ts) are typed without importing the registry that
 * imports them.
 */

/**
 * The value a route's key takes, as its readers take it:
 * - `string`: a quoted string.
 * - `table`: a quoted table name, its parts joined by `.`.
 * - `column`: one column name.
 * - `columns`: one column name, or a list of them.
 * - `fields`: a list of field names.
 * - `duration`: a whole number above 0 and a unit, `s`, `m`, `h`, `d` or `w`
 *   (`"2d"`).
 * - `duration-or-number`: a duration, or an unquoted number.
 * - `flag`: a bare word, with no value.
 * - `properties`: keys the author names (`query_metadata.team=`), each a
 *   string.
 * - `named-values`: keys the author names (`givens.REGION=`), each a value
 *   or a list of values.
 * - `integer`: an unquoted whole number.
 * - `number`: an unquoted finite number.
 * - `strings`: a quoted string, or a list of them.
 * - `values`: a list of values, or one quoted string.
 * - `rows`: a list of rows, each `{ column=value … }`.
 * - `cases`: a list of cases, each `{ id="…" … }`.
 * - `fixture-rows`: a list of `{ table="<connection>.<table>" rows=[…] }`.
 * - a list of words: one of them, quoted or bare.
 */
export type KeyValue =
   | "string"
   | "table"
   | "column"
   | "columns"
   | "fields"
   | "duration"
   | "duration-or-number"
   | "flag"
   | "properties"
   | "named-values"
   | "integer"
   | "number"
   | "strings"
   | "values"
   | "rows"
   | "cases"
   | "fixture-rows"
   | readonly string[];

/** One key of a route's tag, typed (`RouteSpec.keyTypes`). */
export interface KeySpec {
   /** Absent on a key refused whatever its value ({@link refusedAs}). */
   value?: KeyValue;
   /** The note is refused without it. */
   required?: true;
   /**
    * Other keys, each with its value, the key must be written beside: a note
    * that writes it without them is refused.
    */
   needs?: Readonly<Record<string, string>>;
   /**
    * The key passes the route's key check, and a later check then refuses
    * every note that writes it, with this code.
    */
   refusedAs?: string;
   /**
    * On a view or a named query, where the route stores a result: how a
    * note writing the key is refused there, `<route>-view-invalid` (or
    * `-query-invalid`) or `<route>-retired-key`. Absent, it is read there as
    * on a source.
    */
   onResult?: "invalid" | "retired-key";
   /** The reader takes the key but does not check its value's type. */
   unchecked?: true;
   /** What else bounds the value, in a phrase. */
   note?: string;
}
