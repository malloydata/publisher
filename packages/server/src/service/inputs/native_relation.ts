// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How two native types of one column relate: the one comparison of an
 * input's types, for the binding check and the judge (judge.ts). No I/O.
 */

// The leaf modules, not the barrel: the barrel imports this module's callers.
import { spelledType } from "../materialization/domain/column_contract";
import { losslessWidening } from "../materialization/domain/lossless_widening";
import {
   releaseSpelling,
   withLimits,
} from "../materialization/domain/native_synonyms";
import { duckdb1TypeName } from "./duckdb_contract_types";

/**
 * How native type `to` relates to `from`: `same` (one spelling, case and
 * spacing aside), `widened` (every value of `from` is one of `to`, by the one
 * rule, {@link losslessWidening}), or `changed`.
 */
export function nativeChange(
   from: string,
   to: string,
): "same" | "widened" | "changed" {
   from = duckdb1TypeName(from);
   to = duckdb1TypeName(to);
   if (spelledType(from, undefined) === spelledType(to, undefined)) {
      return "same";
   }
   return losslessWidening(from, to) ? "widened" : "changed";
}

/**
 * How a live column's native type relates to a contract's, as this release
 * reads both: `same` spelled alike, `remapped` when they are two spellings
 * of one type on `dialect` (a release's reading, never the warehouse's),
 * else `widened` or `changed` ({@link nativeChange}, on either spelling).
 * `narrowed` is a `widened` that holds only while a bare type's own limits are
 * left out: it is answered as a wider one is, and told apart from it.
 */
export function nativeRelation(
   from: string,
   to: string,
   dialect: string | undefined,
): "same" | "remapped" | "widened" | "narrowed" | "changed" {
   const raw = nativeChange(from, to);
   if (raw === "same") return "same";
   const a = releaseSpelling(duckdb1TypeName(from), dialect);
   const b = releaseSpelling(duckdb1TypeName(to), dialect);
   if (a === b) return "remapped";
   if (raw !== "widened" && !losslessWidening(a, b)) return "changed";
   return losslessWidening(withLimits(a, dialect), withLimits(b, dialect))
      ? "widened"
      : "narrowed";
}
