// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The time zone a joined source's stored day, week or month was cut in: the
 * served copy restates a stored truncation, which is the same value only in
 * the zone it was cut in (`checkZonedColumns`). Read off the author's
 * compiled sources; nothing here compiles.
 */

import {
   anyTimezone,
   queryBaseOf,
   reachedJoins,
   sameZone,
   stagesZone,
} from "../../model/ir/compiled_model";
import { activeName } from "../../model/ir/fields";
import { fieldPathsIn } from "../reads/gate_paths";

/** One zone (`zone` undefined is UTC, Malloy's default), or no one zone. */
export type CutZone = { zone: string | undefined } | undefined;

interface Source {
   query?: { structRef?: unknown; pipeline?: unknown };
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

/**
 * The zones that queries of joined sources cut the days `path` reads in, from
 * `source`: through its joins and its dimensions, to each truncation a
 * query-shaped source outputs. Empty when it reads none: a day a source cuts
 * in a dimension of its own is cut in its reader's zone.
 */
export function cutZonesOf(
   source: unknown,
   path: readonly string[],
   seen: ReadonlySet<unknown> = new Set(),
   /** The source whose query cut its days: for a record, the one holding it. */
   cutBy = source as Source,
): CutZone[] {
   const from = source as Source;
   const field = fieldsOf(from).find((f) => activeName(f) === path[0]);
   if (field === undefined || seen.has(field)) return [];
   const within = new Set([...seen, field]);
   if (field.join !== undefined) {
      const by = isRecord(field) ? cutBy : field;
      return cutZonesOf(field, path.slice(1), within, by);
   }
   if (field.e !== undefined) {
      return fieldPathsIn(field.e).flatMap((p) =>
         cutZonesOf(from, p, within, cutBy),
      );
   }
   return isCut(cutBy, field) ? [queryCutZone(cutBy)] : [];
}

/** The one zone of `zones`; undefined when they are not one. */
export function oneZone(zones: readonly CutZone[]): CutZone {
   const [first, ...rest] = zones;
   return rest.every((z) => z && first && sameZone(z.zone, first.zone))
      ? first
      : undefined;
}

/**
 * The one zone every truncation a query-shaped source outputs was cut in, by
 * its own stages or by the query of a source they join.
 */
export function queryCutZone(source: unknown): CutZone {
   const { query } = source as Source;
   if (query === undefined) return undefined;
   if (!anyTimezone(query)) return { zone: undefined };
   const base = queryBaseOf(source);
   return oneZone([
      stagesZone(source),
      ...(base && cutsDays(base) ? [queryCutZone(base)] : []),
      ...reachedJoins(query).flatMap(joinCutZones),
   ]);
}

/**
 * Whether a query-shaped source runs over another query whose days were cut
 * in a zone other than UTC, or not in one: it may pass one on, though it sets
 * no zone itself.
 */
export function overZonedCut(source: unknown): boolean {
   const base = queryBaseOf(source);
   if (!base || !cutsDays(base)) return false;
   const cut = queryCutZone(base);
   return cut === undefined || !sameZone(cut.zone, undefined);
}

/** Whether a query-shaped source's query reaches a join that holds a cut day. */
export function joinsCutDays(source: unknown): boolean {
   const { query } = source as Source;
   return (
      query !== undefined &&
      reachedJoins(query).some((j) => joinCutZones(j).length > 0)
   );
}

/** The zones of every day the queries of a source, and of its joins, cut. */
function joinCutZones(source: unknown): CutZone[] {
   const from = source as Source;
   const fields = fieldsOf(from);
   return [
      ...(cutsDays(from) ? [queryCutZone(from)] : []),
      ...fields.filter((f) => f.join !== undefined).flatMap(joinCutZones),
   ];
}

/** Whether a query-shaped source's own query outputs a truncation, or nests one. */
function cutsDays(source: Source, within = source): boolean {
   return fieldsOf(within).some((f) =>
      isRecord(f) ? cutsDays(source, f) : isCut(source, f),
   );
}

/** Whether `field` is a record, or an array of them, as a nest outputs. */
function isRecord(field: Field): boolean {
   return field.type === "record" || field.type === "array";
}

/** Whether `field` is a truncation `source`'s own query outputs. */
function isCut(source: Source, field: Field): boolean {
   return (
      source.query !== undefined &&
      field.e === undefined &&
      typeof field.timeframe === "string" &&
      (field.type === "timestamp" || field.type === "timestamptz")
   );
}

function fieldsOf(source: Source): Field[] {
   return Array.isArray(source.fields) ? source.fields : [];
}
