// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The compiler-internal slots of a compiled Malloy object, read in one
 * place: a `Model`'s `ModelDef`, a persist source's own `SourceDef`, its
 * explore and the model it was planned in, and the facts read off a compiled
 * source that more than one reader needs (its declared primary key, the time
 * zone it sets, a field's access modifier).
 *
 * Malloy keeps these slots internal (`_modelDef`, `_sourceDef`, `_explore`),
 * so a Malloy upgrade that moves one breaks this module alone. Every reader
 * outside `model/ir` goes through it; materialization's IR ratchet
 * (`layer_rules.spec.ts`) holds that.
 *
 * Pure: reads only what it is handed.
 */

import type { Model, ModelDef } from "@malloydata/malloy";

/** The `ModelDef` a compiled `Model` (or anything carrying one) holds. */
export function modelDefOf<T extends { _modelDef: unknown }>(
   model: T,
): T["_modelDef"] {
   return model._modelDef;
}

/**
 * The `ModelDef` a compiled `Model` holds, typed for a reader that holds the
 * model only to read its definition: {@link modelDefOf} with no type
 * parameter in the way.
 */
export function modelDefOfModel(model: { _modelDef: ModelDef }): ModelDef {
   return modelDefOf(model);
}

/**
 * Has `model` compile queries with `queryModel`, which was built from the same
 * `ModelDef`. Building one takes long, and nothing in it but the `ModelDef` counts.
 */
export function shareQueryModel(
   model: Model,
   queryModel: Model["queryModel"],
): void {
   // MALLOY-GAP(unfiled): `_loadModelFromModelDef` takes no query model, though
   // the `Model` it makes does.
   model["_queryModel"] = queryModel;
}

/** How many query-shaped sources up {@link upstreamQueryStages} reads. */
const MAX_UPSTREAM_QUERIES = 50;

/**
 * The stages of each query-shaped source a compiled query-shaped source's
 * query reads, nearest first, at any depth: the query of the source its
 * `->` starts from, that source's own, and so on. A `#(materialize)` build
 * is a select over the author's source, whose own query is the first of
 * these. Empty for a source that is not query-shaped.
 */
export function upstreamQueryStages(def: unknown): unknown[] {
   const stages: unknown[] = [];
   // eslint-disable-next-line @typescript-eslint/no-explicit-any
   let upstream: any = (def as any)?.query?.structRef;
   for (let depth = 0; depth < MAX_UPSTREAM_QUERIES; depth++) {
      const query = upstream?.query;
      if (query === null || typeof query !== "object") break;
      stages.push(...(Array.isArray(query.pipeline) ? query.pipeline : []));
      upstream = query.structRef;
   }
   return stages;
}

/** {@link modelDefOf}, or undefined for no model, or one that holds none. */
export function modelDefIfAny<T extends { _modelDef?: unknown }>(
   model: T | undefined,
): T["_modelDef"] | undefined {
   return model?._modelDef;
}

/** A persist source's own compiled `SourceDef`. */
export function sourceDefOf<T extends { _sourceDef: unknown }>(
   source: T,
): T["_sourceDef"] {
   return source._sourceDef;
}

/** A persist source's compiled explore (its fields as Malloy presents them). */
export function exploreOf<T extends { _explore: unknown }>(
   source: T,
): T["_explore"] {
   // MALLOY-GAP(unfiled): PersistSource.explore. The public route,
   // Model.getExploreByName(source.name), resolves a persisted dependency
   // that is in no namespace to another source of that name
   // (persist_source_columns.spec.ts).
   return source._explore;
}

/**
 * A persist source's output columns, by name (its `as` name when it has one),
 * IR type and numeric subtype (`numberType`, for a number), in order: what
 * its table holds.
 */
export function outputColumnsOf(source: {
   _explore: { structDef: unknown };
}): [string | undefined, string | undefined, string | undefined][] {
   // MALLOY-GAP(unfiled): a public numeric subtype on NumberField (integer or
   // float); the public Field reads only `number`, and `intrinsicFields`
   // leaves out the fields an `extend` computes, which this list keeps.
   const fields =
      (source._explore.structDef as { fields?: unknown[] }).fields ?? [];
   return fields.map((f) => {
      const field = f as {
         name?: string;
         as?: string;
         type?: string;
         numberType?: string;
      };
      return [field.as ?? field.name, field.type, field.numberType];
   });
}

/** The `ModelDef` of the model a persist source was planned in, if it holds one. */
export function plannedModelDefOf(source: {
   _model?: { _modelDef?: unknown };
}): unknown {
   return source._model?._modelDef;
}

/**
 * A compiled field's access modifier when it is not public, or undefined. Fails
 * closed: a modifier it does not know reads as private. The one reader of `accessModifier` for P3: the
 * plan, the build copy's selectable set and the bind guard's access proof.
 */
export function hiddenAccess(field: {
   accessModifier?: unknown;
}): "private" | "internal" | undefined {
   if (field.accessModifier == null || field.accessModifier === "public") {
      return undefined;
   }
   return field.accessModifier === "internal" ? "internal" : "private";
}

/** A compiled source's declared `primary_key:`, if it has one. */
export function primaryKeyOf(def: unknown): string | undefined {
   const key = (def as { primaryKey?: unknown } | undefined)?.primaryKey;
   return typeof key === "string" ? key : undefined;
}

/**
 * The time zone a compiled source or query stage sets itself, exactly as it
 * is recorded (`queryTimezone`): for a comparison of two that must agree
 * whatever either holds.
 */
export function recordedTimezoneOf(def: unknown): unknown {
   return (def as { queryTimezone?: unknown } | undefined)?.queryTimezone;
}

/** The time zone a compiled source or query stage sets, when it names one. */
export function timezoneOf(def: unknown): string | undefined {
   const zone = recordedTimezoneOf(def);
   return typeof zone === "string" && zone !== "" ? zone : undefined;
}

/**
 * The query time zone a compiled source's rows are computed in: its own,
 * or, for a query-shaped source, the last stage of its pipeline that sets
 * one, as Malloy applies them.
 */
export function queryTimezoneOf(structDef: unknown): string | undefined {
   const def = structDef as
      | {
           queryTimezone?: unknown;
           query?: { pipeline?: readonly { queryTimezone?: unknown }[] };
        }
      | undefined;
   let tz: unknown = def?.queryTimezone;
   for (const stage of def?.query?.pipeline ?? []) {
      if (typeof stage?.queryTimezone === "string") tz = stage.queryTimezone;
   }
   return typeof tz === "string" && tz !== "" ? tz : undefined;
}

/**
 * Whether two query time zones are one: unset is `'UTC'`, Malloy's default,
 * which compiles to the same SQL. Only that spelling: an alias such as
 * `'Etc/UTC'` is another zone, since a dialect may not know it (MySQL without
 * its time zone tables converts it to NULL).
 */
export function sameZone(
   a: string | undefined,
   b: string | undefined,
): boolean {
   const utc = (z: string | undefined) => (z === "UTC" ? undefined : z);
   return utc(a) === utc(b);
}

/**
 * The one zone a query-shaped source's query computes every timestamp
 * truncation it outputs in: each stage's own `timezone:`, and, for a stage
 * that sets none, the zone of the base the query runs on, written inline (as
 * Malloy compiles a query-shaped source, carrying the zone it inherits).
 * Only over a base that is not itself query-shaped, so each truncation is
 * computed by one of these stages: a base's query may pass through a
 * truncation it computed in its own zone, and so may a joined source's
 * ({@link joinsZonedQuery}). Undefined when the base is query-shaped or not
 * inline, when such a join is reached, or the zones are not all one.
 */
export function queryStageZone(
   def: unknown,
): { zone: string | undefined } | undefined {
   return joinsZonedQuery(def) ? undefined : ownStageZone(def);
}

/** The `timezone:` a compiled source or stage sets. */
function zoneOf(node: unknown): string | undefined {
   const zone = (node as { queryTimezone?: unknown } | null)?.queryTimezone;
   return typeof zone === "string" && zone !== "" ? zone : undefined;
}

/**
 * The zone a query's stage runs in whatever it reads: the one it sets, else
 * UTC where it has an `extend:` block, which keeps Malloy from passing on
 * the zone of what it reads. Undefined when it runs in that. A nest's
 * `extend:` changes nothing.
 */
export function fixedZoneOf(stage: unknown): string | undefined {
   const extended = (stage as { extendSource?: unknown } | null)?.extendSource;
   return zoneOf(stage) ?? (extended === undefined ? undefined : "UTC");
}

/** {@link queryStageZone}, whatever a joined source's query computed in. */
export function ownStageZone(
   def: unknown,
): { zone: string | undefined } | undefined {
   const query = (
      def as { query?: { structRef?: unknown; pipeline?: unknown } } | undefined
   )?.query;
   const stages = Array.isArray(query?.pipeline) ? query.pipeline : [];
   if (stages.length === 0) return undefined;
   const base = query?.structRef as
      | { query?: unknown; type?: unknown }
      | null
      | undefined;
   if (
      base === null ||
      typeof base !== "object" ||
      base.query !== undefined ||
      base.type === "query_source"
   ) {
      return undefined;
   }
   const own = stages.map(fixedZoneOf);
   const zones = own.filter((z) => z !== undefined) as (string | undefined)[];
   if (own.some((z) => z === undefined)) zones.push(zoneOf(base));
   const [first, ...rest] = zones;
   return rest.every((z) => sameZone(z, first)) ? { zone: first } : undefined;
}

/**
 * The one time zone the days a query-shaped source outputs were cut in, or
 * undefined where it has none, and a query reading them is answered live.
 *
 * The rule: they have one zone only when every stage its query reads through
 * (its own, its base's, its joins', a nest's included) runs in the same one.
 * Where a day was cut is not traced: no stage could have cut it in another.
 * Malloy keeps no stage's zone in the compiled model; day_cut_zone.spec.ts
 * compares the ones derived here with the SQL it writes.
 */
export function dayCutZone(
   def: unknown,
): { zone: string | undefined } | undefined {
   const { query } = (def ?? {}) as { query?: unknown };
   if (query === undefined) return undefined;
   if (!anyTimezone(query)) return { zone: undefined };
   const zones = new Set<string>();
   stageZonesInto(zones, def);
   const [zone] = zones;
   return zones.size === 1 && zone !== NO_ONE_ZONE ? { zone } : undefined;
}

/**
 * The one zone of every query in reach of a source: those it is built on and
 * those of its joins, at any depth. A day it reads that a query cut was cut
 * in that zone, whatever expression reads it. Empty where no query is in
 * reach, `[undefined]` where their zones differ. Its own `timezone:` is not
 * one: a day it cuts itself is cut in its reader's zone.
 */
export function zoneInReach(
   def: unknown,
): ({ zone: string | undefined } | undefined)[] {
   if (!anyTimezone(def)) return [{ zone: undefined }];
   const zones = new Set<string>();
   withJoinsZonesInto(zones, def, 0);
   if (zones.size === 0) return [];
   const [zone] = zones;
   return [zones.size === 1 && zone !== NO_ONE_ZONE ? { zone } : undefined];
}

/** Among a source's zones: a stage that may cut a day in any. */
const NO_ONE_ZONE = "";

/** The pipeline of every nest of a stage, at any depth, as Malloy inlines it. */
export function nestsOf(stage: unknown): unknown[][] {
   const fields = (stage as { queryFields?: unknown } | null)?.queryFields;
   return (Array.isArray(fields) ? fields : [])
      .filter((f) => f?.type === "turtle")
      .map((f) => (Array.isArray(f.pipeline) ? f.pipeline : []))
      .flatMap((pipeline) => [pipeline, ...pipeline.flatMap(nestsOf)]);
}

/** Adds the zone of every stage `def`'s query reads through ({@link dayCutZone}). */
function stageZonesInto(zones: Set<string>, def: unknown, depth = 0): void {
   const { query } = (def ?? {}) as {
      query?: { structRef?: unknown; pipeline?: unknown };
   };
   if (query === undefined) return;
   const base = query.structRef as { queryTimezone?: unknown } | null;
   const stages = Array.isArray(query.pipeline) ? query.pipeline : [];
   if (
      depth > MAX_WALK_DEPTH ||
      stages.length === 0 ||
      base === null ||
      typeof base !== "object"
   ) {
      zones.add(NO_ONE_ZONE);
      return;
   }
   // The zone of what the stage reads: its base, or the stage before it.
   let input = zoneOf(base);
   for (const stage of stages) {
      const zone = fixedZoneOf(stage) ?? input;
      zones.add(zone ?? "UTC");
      for (const nest of nestsOf(stage)) {
         if (nest.length === 0) zones.add(NO_ONE_ZONE);
         nest.forEach((s, i) => {
            // Without one of its own it has the input's, not its enclosing
            // stage's; that only when the input has none, and it is added.
            const nested = zoneOf(s) ?? (i > 0 ? "UTC" : input);
            if (nested) zones.add(nested);
         });
      }
      input = zone;
   }
   stageZonesInto(zones, base, depth + 1);
   for (const join of reachedJoins(query)) {
      withJoinsZonesInto(zones, join, depth + 1);
   }
}

/** {@link stageZonesInto} for a source and everything it joins. */
function withJoinsZonesInto(
   zones: Set<string>,
   def: unknown,
   depth: number,
): void {
   stageZonesInto(zones, def, depth);
   const { fields } = def as { fields?: unknown };
   for (const f of Array.isArray(fields) ? fields : []) {
      if (f?.join !== undefined && depth <= MAX_WALK_DEPTH) {
         withJoinsZonesInto(zones, f, depth + 1);
      }
   }
}

/**
 * Whether a query-shaped source runs over another query whose days were not
 * cut in UTC, or not in one zone: it may pass one on, though it sets no zone.
 */
export function overZonedQuery(def: unknown): boolean {
   const base = (def as { query?: { structRef?: unknown } } | undefined)?.query
      ?.structRef as { query?: unknown } | null | undefined;
   if (base?.query === undefined) return false;
   const cut = dayCutZone(base);
   return cut === undefined || !sameZone(cut.zone, undefined);
}

/**
 * The timestamp truncations a query-shaped source outputs that its query
 * computed in a zone other than the default (a stage's own `timezone:`, or
 * one the query inherits from the source it runs on), by name: each holds
 * the value truncated there, which a truncation again in another zone
 * changes. When {@link queryStageZone} cannot name the zone, every one is
 * listed. Empty for a source that is not query-shaped, or whose query
 * computes in the default zone.
 */
export function stageZonedTruncations(def: unknown): Set<string> {
   const d = def as
      | {
           query?: unknown;
           fields?: {
              name?: unknown;
              as?: unknown;
              type?: unknown;
              e?: unknown;
              timeframe?: unknown;
           }[];
        }
      | undefined;
   if (d?.query === undefined) return new Set();
   if (queryTimezoneOf(d) === undefined && !anyTimezone(d.query)) {
      return new Set();
   }
   const stage = queryStageZone(d);
   if (stage !== undefined && sameZone(stage.zone, undefined)) {
      return new Set();
   }
   return new Set(
      (d.fields ?? [])
         .filter(
            (f) =>
               typeof f.timeframe === "string" &&
               f.e === undefined &&
               (f.type === "timestamp" || f.type === "timestamptz"),
         )
         .map((f) => String(f.as ?? f.name)),
   );
}

/**
 * Whether a query-shaped source's query reaches, through a join, a source
 * whose own query sets a zone (`visits is raw -> { timezone: …; … }`): a
 * truncation it passes through was cut in that zone, not in one its stages
 * or its base name. Every query it is built on is read, and a stage that
 * does not record its joins counts each one.
 */
export function joinsZonedQuery(def: unknown, depth = 0): boolean {
   if (depth > MAX_WALK_DEPTH) return true;
   const query = (def as { query?: { structRef?: unknown } } | undefined)
      ?.query;
   return (
      query !== undefined &&
      (reachedJoins(query).some(holdsZonedQuery) ||
         joinsZonedQuery(query.structRef, depth + 1))
   );
}

/** The joins a query's own stages reach: every one, where a stage records none. */
function reachedJoins(query: {
   structRef?: unknown;
   pipeline?: unknown;
}): unknown[] {
   const stages = (Array.isArray(query.pipeline) ? query.pipeline : []) as (
      | { activeJoins?: unknown; extendSource?: unknown }
      | undefined
   )[];
   const reached = stages.every((s) => Array.isArray(s?.activeJoins))
      ? new Set(
           stages.flatMap((s) =>
              (s!.activeJoins as { path?: unknown[] }[]).map((j) =>
                 String(j.path?.[0]),
              ),
           ),
        )
      : undefined;
   const base = query.structRef as { fields?: unknown } | null | undefined;
   return [base?.fields, ...stages.map((s) => s?.extendSource)]
      .flatMap((fields) => (Array.isArray(fields) ? fields : []))
      .filter(
         (f) =>
            f?.join !== undefined &&
            (reached === undefined || reached.has(String(f.as ?? f.name))),
      );
}

/**
 * Whether a joined source is, or joins, one whose query sets a zone. Its own
 * `timezone:` alone sets none: a join is read in the zone of its reader.
 */
export function holdsZonedQuery(def: unknown): boolean {
   const d = def as { query?: unknown; fields?: unknown } | undefined;
   if (d?.query !== undefined && anyTimezone(d.query)) return true;
   return (Array.isArray(d?.fields) ? d.fields : []).some(
      (f) => f?.join !== undefined && holdsZonedQuery(f),
   );
}

/** Whether any part of a compiled query sets a `queryTimezone`. */
export function anyTimezone(node: unknown, depth = 0): boolean {
   if (!node || typeof node !== "object" || depth > MAX_WALK_DEPTH) {
      return depth > MAX_WALK_DEPTH;
   }
   return Object.entries(node).some(([k, v]) =>
      k === "queryTimezone"
         ? typeof v === "string" && v !== ""
         : anyTimezone(v, depth + 1),
   );
}

/** Max IR depth to walk; deep enough for real sources, a hang backstop. */
const MAX_WALK_DEPTH = 200;

/**
 * Whether a slice of compiled IR reads a given, by EITHER a `{node:'given'}`
 * reference or a non-empty `givenUsage` summary, so a compiler that prunes one
 * of the two signals cannot make a given read clean. Throws past a depth
 * bound, which every caller treats as a read.
 */
export function readsAGiven(
   node: unknown,
   seen: WeakSet<object> = new WeakSet(),
   depth = 0,
): boolean {
   if (depth > MAX_WALK_DEPTH) {
      throw new Error("given walk exceeded max depth");
   }
   if (node === null || typeof node !== "object") return false;
   if (seen.has(node as object)) return false;
   seen.add(node as object);

   if (Array.isArray(node)) {
      return node.some((item) => readsAGiven(item, seen, depth + 1));
   }
   const record = node as Record<string, unknown>;
   if (record.node === "given" || record.node === "givenReference") return true;
   if (record.givenRef !== undefined) return true;
   const summary = record.refSummary as { givenUsage?: unknown[] } | undefined;
   if (summary?.givenUsage && summary.givenUsage.length > 0) return true;
   if (Array.isArray(record.givenUsage) && record.givenUsage.length > 0) {
      return true;
   }
   return Object.values(record).some((v) => readsAGiven(v, seen, depth + 1));
}

/**
 * The verbatim text of each of a compiled source's `where:` terms that reads
 * a given ({@link readsAGiven}), sorted: what a routed compile that writes
 * them again must carry, compared with live's by text. Undefined when the
 * filter list, or a given-reading term's text, cannot be read (fail closed).
 */
export function givenWhereCodes(def: unknown): string[] | undefined {
   const list = (def as { filterList?: unknown } | undefined)?.filterList;
   if (list === undefined) return [];
   if (!Array.isArray(list)) return undefined;
   const codes: string[] = [];
   try {
      for (const term of list) {
         if (!readsAGiven(term)) continue;
         const code = (term as { code?: unknown } | null)?.code;
         if (typeof code !== "string" || code === "") return undefined;
         codes.push(code);
      }
   } catch {
      return undefined;
   }
   return codes.sort();
}
