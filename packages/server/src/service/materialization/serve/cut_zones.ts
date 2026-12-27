// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The time zone a joined source's stored day, week or month was cut in: the
 * served copy restates a stored truncation, which is the same value only in
 * the zone it was cut in (`checkZonedColumns`). Which zone that is, or that
 * it has none, is `dayCutZone`'s rule (model/ir); here is only which sources
 * cut the days a column reads. Read off the author's compiled sources;
 * nothing here compiles.
 */

import {
   dayCutZone,
   sameZone,
   zoneInReach,
} from "../../model/ir/compiled_model";
import { activeName } from "../../model/ir/fields";
import { fieldPathsIn } from "../reads/gate_paths";

/** One zone (`zone` undefined is UTC, Malloy's default), or no one zone. */
export type CutZone = { zone: string | undefined } | undefined;

interface Source {
   fields?: Field[];
}
interface Field extends Source {
   name?: unknown;
   as?: unknown;
   e?: unknown;
   join?: unknown;
   type?: unknown;
   timeframe?: unknown;
}

/** The expression nodes that give a value of a field they name, or none. */
const READ_WHOLE: ReadonlySet<unknown> = new Set([
   "field",
   "trunc",
   "delta",
   "cast",
   "case",
   "coalesce",
   "()",
   "null",
   "timestampLiteral",
   "timestamptzLiteral",
   "dateLiteral",
   // What a `pick` compares.
   "=",
   "!=",
   ">",
   "<",
   ">=",
   "<=",
   "and",
   "or",
   "not",
   "is-null",
   "is-not-null",
   "true",
   "false",
   "stringLiteral",
   "numberLiteral",
]);

/**
 * The zones the days `path` reads were cut in, from `source`: through its
 * joins and its dimensions, to each truncation a query-shaped source outputs.
 * Empty when it reads none: a day a source cuts in a dimension of its own is
 * cut in its reader's zone. What is not recognized has the one zone of every
 * query in reach, and no one zone where they differ: no function can bring in
 * a day cut in another.
 *
 * `cutBy` is the source whose query cut the days found here, null when the
 * caller reads those itself.
 */
export function cutZonesOf(
   source: unknown,
   path: readonly string[],
   cutBy: unknown = source,
   seen: ReadonlySet<unknown> = new Set(),
): CutZone[] {
   const fields = (source as Source).fields;
   const field = (Array.isArray(fields) ? fields : []).find(
      (f) => activeName(f) === path[0],
   );
   if (field === undefined || seen.has(field)) {
      return zoneInReach(source);
   }
   const within = new Set([...seen, field]);
   if (field.join !== undefined) {
      const isRecord = field.type === "record" || field.type === "array";
      const by = isRecord ? cutBy : field;
      return cutZonesOf(field, path.slice(1), by, within);
   }
   if (field.e !== undefined) {
      if (!readWhole(field.e)) return zoneInReach(source);
      return fieldPathsIn(field.e).flatMap((p) =>
         cutZonesOf(source, p, cutBy, within),
      );
   }
   const isDay =
      typeof field.timeframe === "string" &&
      (field.type === "timestamp" || field.type === "timestamptz");
   return isDay && cutBy !== null ? [dayCutZone(cutBy)] : [];
}

/** Whether every node of an expression is one {@link READ_WHOLE} lists. */
function readWhole(e: unknown): boolean {
   if (e === null || typeof e !== "object") return true;
   const { node, kids, e: inner } = e as Record<string, unknown>;
   const parts = [inner, ...Object.values(kids ?? {}).flat()];
   return READ_WHOLE.has(node) && parts.every(readWhole);
}

/** The one zone of `zones`; undefined when they are not one. */
export function oneZone(zones: readonly CutZone[]): CutZone {
   const [first, ...rest] = zones;
   return rest.every((z) => z && first && sameZone(z.zone, first.zone))
      ? first
      : undefined;
}
