// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ModelDef } from "@malloydata/malloy";
import { parseSourceID } from "../../core/source_identity";
import { queriesRun, type PreparedQueryView } from "./prepared_query";
import {
   modelSources,
   nextSourceInChain,
   ownArgumentsOtherThanDefaults,
   parametersOf,
} from "./source_graph";

/**
 * Which views an extract's compiled query reaches, read from the compiled
 * model rather than its text (docs/extracts.md, "An extract over a stored
 * source"). Malloy copies a view's pipeline into every query that reaches
 * it, by a call, a nest, another view built on it, a join to it or a
 * query-shaped source over it, and each copied field keeps the location of
 * the view's own text. A view is reached when any location in what the
 * query reads falls inside that view's declaration.
 *
 * Each view is named by its declaring source: the source whose own
 * definition holds the view's text. An extension or an import alias carries
 * the view at the same location, so a call through one reaches the
 * declaring source's view, while a different view of the same name, from
 * another base, is a different view.
 *
 * A reach is `head` when it is the query's own leading stages, the view's
 * pipeline as a call at the head writes it, and `other` anywhere else (a
 * nest, a join, a source the query reads, a later stage). Pure.
 */

/** One view the compiled query reaches, by its declaring source. */
export interface ViewRead {
   source: string;
   view: string;
   /** Reached as the query's leading stages: a call at its head. */
   head: boolean;
   /** Reached anywhere else. */
   other: boolean;
   /**
    * Its copied stages carry no location inside its own text, so this walk
    * cannot tell where the query reaches it: a reader decides it some other
    * way, and never takes `head` and `other` as the answer.
    */
   unlocated?: boolean;
}

interface Position {
   line: number;
   character: number;
}
interface Location {
   url: string;
   range: { start: Position; end: Position };
}

type Json = Record<string, unknown>;

/**
 * Keys that repeat locations a query already holds: its summary of the
 * fields it uses, and the shape of its result.
 */
const SKIPPED: ReadonlySet<string> = new Set([
   "refSummary",
   "expandedFieldUsage",
   "outputStruct",
]);

function locationOf(value: unknown): Location | undefined {
   if (!value || typeof value !== "object") return undefined;
   const v = value as Json;
   const range = v.range as Location["range"] | undefined;
   return typeof v.url === "string" &&
      range?.start !== undefined &&
      range?.end !== undefined
      ? (v as unknown as Location)
      : undefined;
}

function before(a: Position, b: Position): boolean {
   return a.line < b.line || (a.line === b.line && a.character <= b.character);
}

/** Whether `inner` lies within `outer`. */
function within(inner: Location, outer: Location): boolean {
   return (
      inner.url === outer.url &&
      before(outer.range.start, inner.range.start) &&
      before(inner.range.end, outer.range.end)
   );
}

function same(a: Location, b: Location): boolean {
   return within(a, b) && within(b, a);
}

interface Declared {
   source: string;
   view: string;
   at: Location;
   /** Whether any stage of its own carries a location inside its text. */
   located: boolean;
}

/** Every location anywhere in `node`. */
function locationsIn(node: unknown, out: Location[] = []): Location[] {
   if (Array.isArray(node)) {
      for (const item of node) locationsIn(item, out);
   } else if (node && typeof node === "object") {
      for (const [key, value] of Object.entries(node as Json)) {
         const at =
            key === "at" || key === "location" ? locationOf(value) : undefined;
         if (at) out.push(at);
         else locationsIn(value, out);
      }
   }
   return out;
}

/** Every view a top-level source of `contents` declares in its own text. */
function declaredViews(contents: Json): Declared[] {
   const out: Declared[] = [];
   for (const [name, entry] of Object.entries(contents)) {
      if (!entry || typeof entry !== "object") continue;
      const def = entry as Json;
      const own = locationOf(def.location);
      if (!own || !Array.isArray(def.fields)) continue;
      for (const field of def.fields as Json[]) {
         const at = locationOf(field?.location);
         if (
            field?.type !== "turtle" ||
            !at ||
            typeof field.name !== "string"
         ) {
            continue;
         }
         if (!within(at, own)) continue;
         const located = locationsIn(field.pipeline).some(
            (inner) => within(inner, at) && !same(inner, at),
         );
         out.push({ source: name, view: field.name, at, located });
      }
   }
   return out;
}

/**
 * The views the compiled query `queryName` of `contents` (a model's
 * `_modelDef.contents`) reaches, or undefined when the query is not there.
 */
export function viewReadsOf(
   contents: Json,
   queryName: string,
): ViewRead[] | undefined {
   const query = contents[queryName];
   if (!query || typeof query !== "object") return undefined;
   const declared = declaredViews(contents);
   const head: Location[] = [];
   const other: Location[] = [];
   const namesWalked = new Set<string>();

   const record = (at: Location, into: Location[]) => {
      // A view's declaration carried by an extension is not a read of it.
      if (!declared.some((d) => same(d.at, at))) into.push(at);
   };
   const walkNamed = (name: string) => {
      const bare = parseSourceID(name)?.name ?? name;
      if (namesWalked.has(bare)) return;
      namesWalked.add(bare);
      const def = contents[bare];
      if (def && typeof def === "object") walkStruct(def as Json);
   };
   // A source the query reads: its query when it is query-shaped, and the
   // sources it joins. Its own views are not walked: they are read only
   // when the query reaches them, which copies their pipeline.
   const walkStruct = (struct: Json) => {
      if (struct.query) walk(struct.query, other);
      if (typeof struct.extends === "string") walkNamed(struct.extends);
      if (Array.isArray(struct.fields)) {
         for (const field of struct.fields as Json[]) {
            if (
               field &&
               typeof field === "object" &&
               field.join !== undefined
            ) {
               walkStruct(field);
            }
         }
      }
      if (typeof struct.structRef === "string") walkNamed(struct.structRef);
      else if (struct.structRef && typeof struct.structRef === "object") {
         walkStruct(struct.structRef as Json);
      }
   };
   const walk = (node: unknown, into: Location[]): void => {
      if (Array.isArray(node)) {
         for (const item of node) walk(item, into);
         return;
      }
      if (!node || typeof node !== "object") return;
      const n = node as Json;
      for (const key of ["at", "location"]) {
         const at = locationOf(n[key]);
         if (at) record(at, into);
      }
      for (const [key, value] of Object.entries(n)) {
         if (key === "at" || key === "location" || SKIPPED.has(key)) continue;
         if (key === "structRef") {
            if (typeof value === "string") walkNamed(value);
            else if (value && typeof value === "object")
               walkStruct(value as Json);
            continue;
         }
         if (key === "fields" && Array.isArray(value)) {
            // A struct's own fields: only its joins are read through it.
            for (const field of value as Json[]) {
               if (
                  field &&
                  typeof field === "object" &&
                  field.join !== undefined
               ) {
                  walkStruct(field);
               }
            }
            continue;
         }
         if (key === "queryFields" && Array.isArray(value)) {
            // A nested view is read inside the stage, never as its head.
            for (const field of value as Json[]) {
               walk(field, field?.type === "turtle" ? other : into);
            }
            continue;
         }
         if (key === "extendSource" && Array.isArray(value)) {
            for (const field of value as Json[]) {
               if (
                  field &&
                  typeof field === "object" &&
                  field.join !== undefined
               ) {
                  walkStruct(field);
               } else walk(field, other);
            }
            continue;
         }
         walk(value, into);
      }
   };

   const q = query as Json;
   const pipeline = Array.isArray(q.pipeline) ? (q.pipeline as unknown[]) : [];
   // The leading stages are a head call's when they are one view's: the
   // first stage's, and each next stage whose locations lie in the same view.
   const stageOf = (stage: unknown): Location[] => {
      const found: Location[] = [];
      walk(stage, found);
      return found;
   };
   let headView: Declared | undefined;
   pipeline.forEach((stage, i) => {
      const found = stageOf(stage);
      if (i === 0) {
         headView = declared.find((d) => found.some((at) => within(at, d.at)));
      }
      const inHead =
         headView !== undefined &&
         found.length > 0 &&
         found.every((at) => within(at, headView!.at));
      (i === 0 || inHead ? head : other).push(...found);
      if (i > 0 && !inHead) headView = undefined;
   });
   for (const key of Object.keys(q)) {
      if (key === "pipeline") continue;
      if (key === "structRef") {
         if (typeof q.structRef === "string") walkNamed(q.structRef);
         else if (q.structRef && typeof q.structRef === "object") {
            walkStruct(q.structRef as Json);
         }
         continue;
      }
      if (key === "at" || key === "location" || SKIPPED.has(key)) continue;
      walk(q[key], other);
   }

   const reads: ViewRead[] = [];
   for (const d of declared) {
      if (!d.located) {
         reads.push({
            source: d.source,
            view: d.view,
            head: false,
            other: false,
            unlocated: true,
         });
         continue;
      }
      const inHead = head.some((at) => within(at, d.at));
      const inOther = other.some((at) => within(at, d.at));
      if (inHead || inOther) {
         reads.push({
            source: d.source,
            view: d.view,
            head: inHead,
            other: inOther,
         });
      }
   }
   return reads;
}

/**
 * Each source the compiled query `view` reads with an argument other than
 * its default (`s(cat is 'B')`), itself, through an extension or in a join
 * it uses, with the parameters bound so. `within` names the query-shaped
 * sources the read is inside, extensions of one by it too: a stored table of
 * one of those answers in that read's place. The compiler records no base for
 * an extension of a table-backed source written in the query
 * (`s(cat is 'B') extend { … } -> { … }`), so an argument of a table's read is held
 * against every source it may belong to.
 */
export function argumentReadsOf(
   view: PreparedQueryView,
   modelDef: ModelDef,
): { source: string; arguments: string[]; within: string[] }[] {
   const contents = modelDef.contents as Record<string, unknown>;
   const nameOf = (id: unknown) =>
      typeof id === "string" ? (parseSourceID(id)?.name ?? id) : undefined;
   // The sources `def` is, or extends or renames; never what its query reads.
   const isA = (def: Json | undefined, out: string[] = []): string[] => {
      const { sourceID, extends: base, referenceID } = def ?? {};
      for (const name of [sourceID, base, referenceID].map(nameOf)) {
         if (name === undefined || out.includes(name)) continue;
         out.push(name);
         isA(contents[name] as Json | undefined, out);
      }
      return out;
   };
   const declared = modelSources(modelDef);
   return queriesRun(view, modelDef, new Set()).flatMap((query) =>
      query.reads.flatMap(({ source, arguments: calls }) => {
         const found: ReturnType<typeof argumentReadsOf> = [];
         const boundOn = (def: unknown, params = parametersOf(def)) => {
            const name = nameOf((def as Json).sourceID);
            const bound = calls
               .flatMap((args) => ownArgumentsOtherThanDefaults(args, def))
               .filter((p) => p in params);
            if (name !== undefined && bound.length > 0) {
               found.push({
                  source: name,
                  arguments: [...new Set(bound)],
                  within: query.within.flatMap((w) => isA(w)),
               });
            }
         };
         const chain = new Set<unknown>();
         const owned: Record<string, unknown> = {};
         for (
            let def: unknown = source;
            def && !chain.has(def);
            def = nextSourceInChain(def, modelDef)
         ) {
            chain.add(def);
            const id = (def as Json).sourceID;
            // A read's own copy of a source has its call's arguments.
            const own = id && declared.find((d) => d.sourceID === id);
            if (!own) continue;
            chain.add(own);
            Object.assign(owned, parametersOf(own));
            boundOn(own);
         }
         // Only an extension of a table has a base the chain may not show, and
         // a source on it may declare a parameter of the same name.
         const exempt = (source as Json).type === "table" ? {} : owned;
         for (const def of declared) {
            if (chain.has(def) || readsAnotherTable(def, source)) continue;
            boundOn(
               def,
               Object.fromEntries(
                  Object.entries(parametersOf(def)).filter(
                     ([p]) => !(p in exempt),
                  ),
               ),
            );
         }
         return found;
      }),
   );
}

/** Whether two sources read two tables, so neither is built on the other. */
function readsAnotherTable(a: object, b: object): boolean {
   const [x, y] = [a, b] as Json[];
   return (
      x.type === "table" &&
      y.type === "table" &&
      (x.connection !== y.connection || x.tablePath !== y.tablePath)
   );
}
