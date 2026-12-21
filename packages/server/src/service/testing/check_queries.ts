// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Malloy a field or source test runs: one query that counts the failures,
 * and one that shows them. Every name and value is written through the
 * Malloy-text module (malloy_text.ts), so a field named like a keyword, or a
 * value with a quote in it, is written as Malloy reads it.
 */

import {
   numberLiteral,
   quotedIdentifier,
   quotedPath,
   stringLiteral,
   timeLiteral,
} from "../core/malloy_text";
import type { FieldCheck, TestDeclaration, TestScalar } from "./test_note";

/** What a check runs. */
export interface CheckQueries {
   /** Answers one row with a `failures` count. */
   count?: string;
   /** Answers the failing rows, for a person (on fixtures only). */
   rows?: string;
   /** Answers one row with one value, `v` (a measure), `n` (rows) or `newest`. */
   scalar?: string;
}

/** A number as a Malloy literal, a negative one included. */
function numberValue(n: number): string {
   return n < 0 ? `-${numberLiteral(String(-n))}` : numberLiteral(String(n));
}

/** A value as a Malloy literal. */
export function valueLiteral(v: TestScalar): string {
   if (v === null) return "null";
   if (typeof v === "number") return numberValue(v);
   if (typeof v === "boolean") return v ? "true" : "false";
   if (v instanceof Date) {
      const iso = v.toISOString();
      // Milliseconds are kept when written: `.123Z` is not `.000Z`.
      return iso.endsWith("T00:00:00.000Z")
         ? timeLiteral("date", iso.slice(0, 10))
         : timeLiteral(
              "timestamp",
              iso
                 .slice(0, 23)
                 .replace("T", " ")
                 .replace(/\.000$/, ""),
           );
   }
   return stringLiteral(v);
}

/** A field's name in a check's output: its last path segment. */
export function outputName(path: string): string {
   return path.split(".").pop() ?? path;
}

/** The source and field a test's subject names: `orders.order_id`. */
export function splitSubject(subject: string): {
   source: string;
   field: string;
} {
   const dot = subject.indexOf(".");
   return dot < 0
      ? { source: subject, field: "" }
      : { source: subject.slice(0, dot), field: subject.slice(dot + 1) };
}

/**
 * Output names for the grouped `keys`, each distinct: a key's own last
 * segment, or `key_<i>` for all of them when two would collide
 * (`billing.id`, `shipping.id`).
 */
function keyNames(keys: readonly string[]): string[] {
   const names = keys.map(outputName);
   return new Set(names).size === names.length
      ? names
      : names.map((_n, i) => `key_${i}`);
}

/** A name for the count no grouped output takes: `rows`, else `rows_`, … */
function countAlias(taken: readonly string[]): string {
   let alias = "rows";
   while (taken.includes(alias)) alias += "_";
   return alias;
}

/** The Malloy `check` runs, for `test`. */
export function checkQueries(
   test: TestDeclaration,
   check: FieldCheck,
): CheckQueries {
   const { source, field } =
      test.placement === "query"
         ? { source: test.subject, field: "" }
         : splitSubject(test.subject);
   const S = quotedIdentifier(source);
   const F = quotedPath(field === "" ? source : field);
   const A = quotedIdentifier(outputName(field === "" ? source : field));
   // The count beside a grouped value, named apart from it.
   const N = quotedIdentifier(
      countAlias([outputName(field === "" ? source : field)]),
   );
   const limit = numberLiteral(String(test.limit));
   // malloy-text: the author's own Malloy filter, as written in their #(test) where= note
   const filter = test.where;
   const scope = filter === undefined ? "" : `where: (${filter}); `;

   switch (check.kind) {
      case "not_null":
         if (check.fields) {
            const anyNull = check.fields
               .map((f) => `${quotedPath(f)} = null`)
               .join(" or ");
            return {
               count: `run: ${S} -> { ${scope}where: ${anyNull}; aggregate: failures is count() }`,
               rows: `run: ${S} -> { ${scope}where: ${anyNull}; select: *; limit: ${limit} }`,
            };
         }
         return test.placement === "measure"
            ? { scalar: `run: ${S} -> { ${scope}aggregate: v is ${F} }` }
            : {
                 count: `run: ${S} -> { ${scope}where: ${F} = null; aggregate: failures is count() }`,
                 rows: `run: ${S} -> { ${scope}where: ${F} = null; select: *; limit: ${limit} }`,
              };
      case "unique": {
         const keys = check.fields ?? [field];
         const names = keyNames(keys);
         const groupBy = keys
            .map((k, i) => `${quotedIdentifier(names[i])} is ${quotedPath(k)}`)
            .join(", ");
         const present = keys
            .map((k) => `where: ${quotedPath(k)} != null; `)
            .join("");
         const n = quotedIdentifier(countAlias(names));
         const dupes = `${scope}${present}group_by: ${groupBy}; aggregate: ${n} is count(); having: ${n} > 1`;
         return {
            count: `run: ${S} -> { ${dupes} } -> { aggregate: failures is count() }`,
            rows: `run: ${S} -> { ${dupes}; order_by: ${n} desc; limit: ${limit} }`,
         };
      }
      case "accepted_values": {
         // malloy-text: each value is written by valueLiteral, whose every branch is an emitter
         const allowed = check.values
            .map((v) => `${F} = ${valueLiteral(v)}`)
            .join(" or ");
         const outside = `${scope}where: ${F} != null; where: not (${allowed})`;
         return {
            count: `run: ${S} -> { ${outside}; aggregate: failures is count() }`,
            rows: `run: ${S} -> { ${outside}; group_by: ${A} is ${F}; aggregate: ${N} is count(); limit: ${limit} }`,
         };
      }
      case "relationships": {
         const from = check.fields ?? [field];
         const target = quotedIdentifier(check.to[0].split(".")[0]);
         const on = from
            .map(
               (f, i) =>
                  `${quotedPath(f)} = __target.${quotedPath(check.to[i].split(".").slice(1).join("."))}`,
            )
            .join(" and ");
         const firstTo = quotedPath(check.to[0].split(".").slice(1).join("."));
         const present = from
            .map((f) => `where: ${quotedPath(f)} != null; `)
            .join("");
         const names = keyNames(from);
         const groupBy = from
            .map((f, i) => `${quotedIdentifier(names[i])} is ${quotedPath(f)}`)
            .join(", ");
         const n = quotedIdentifier(countAlias(names));
         const orphans = `${scope}${present}where: __target.${firstTo} = null`;
         const joined = `${S} extend { join_one: __target is ${target} on ${on} }`;
         return {
            count: `run: ${joined} -> { ${orphans}; aggregate: failures is count() }`,
            rows: `run: ${joined} -> { ${orphans}; group_by: ${groupBy}; aggregate: ${n} is count(); limit: ${limit} }`,
         };
      }
      case "range": {
         if (test.placement === "measure") {
            return { scalar: `run: ${S} -> { ${scope}aggregate: v is ${F} }` };
         }
         const low =
            check.min === undefined ? "" : `${F} < ${numberValue(check.min)}`;
         const high =
            check.max === undefined ? "" : `${F} > ${numberValue(check.max)}`;
         const either = low !== "" && high !== "" ? " or " : "";
         const outside = `${scope}where: ${F} != null; where: (${low}${either}${high})`;
         return {
            count: `run: ${S} -> { ${outside}; aggregate: failures is count() }`,
            rows: `run: ${S} -> { ${outside}; group_by: ${A} is ${F}; aggregate: ${N} is count(); order_by: ${A}; limit: ${limit} }`,
         };
      }
      case "rows":
         return { scalar: `run: ${S} -> { ${scope}aggregate: n is count() }` };
      case "recency":
         return {
            scalar: `run: ${S} -> { ${scope}aggregate: newest is max(${quotedPath(check.field)}) }`,
         };
      case "join_fanout": {
         const through = `${quotedIdentifier(check.join)}.${quotedIdentifier(check.field)}`;
         return {
            scalar: `run: ${S} -> { aggregate: n is count() }`,
            count: `run: ${S} -> { select: ${through} } -> { aggregate: failures is count() }`,
            rows: `run: ${S} -> { select: ${through} }`,
         };
      }
      case "use": {
         const view = quotedIdentifier(check.target);
         // A view runs over the source as written, so a where= filters the
         // source the view reads.
         const over =
            filter === undefined ? S : `${S} extend { where: (${filter}) }`;
         const failing =
            test.placement === "query"
               ? `run: ${view}`
               : `run: ${over} -> ${view}`;
         return {
            count: `${failing} -> { aggregate: failures is count() }`,
            // The sample is limited in the query, so a view with more
            // failing rows than the response cap still shows some.
            rows: `${failing} -> { select: *; limit: ${limit} }`,
         };
      }
   }
}
