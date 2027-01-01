// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Finding the joins a CALLER wrote in a compiled query, and resolving each to
 * the model-declared sources it reaches.
 *
 * A caller join is held to the joined source's gate and to the query boundary
 * as if it were an extra run target (`docs/authorize.md`). Everything here
 * decides on compiler-set facts the caller cannot write: a join's `location`
 * (the author's only when its URL is one of the on-disk model's own files) and
 * its `sourceID` (`name@declaring-url`). Where the IR keeps no such link (an
 * inline `x extend { … }`, and the derivation chain of a caller-declared
 * source), two weaker ones are read: caller text, and the gate notes Malloy
 * copies onto the struct, matched by object and never by what they say. A note
 * the caller writes on a join REPLACES the copied ones, so a join that shows no
 * gate note proves nothing, and one whose note no source here owns is refused.
 *
 * Model-state-free on purpose, so `Model` supplies what only it knows (which
 * names the on-disk model declares) through {@link CallerJoinContext}.
 */

import { parseSourceID } from "../core/source_identity";
import { containsAuthorizeAnnotationTag } from "./authorize";
import { isSourceDef, type ModelDef } from "@malloydata/malloy";
import {
   preparedQueryView,
   resolveStructRefSource,
} from "../model/ir/prepared_query";
import {
   buildDerivationBaseMap,
   buildIsEdgeMap,
   buildJoinBaseMap,
   UNREADABLE_BASE,
} from "../core/query_text";

/**
 * Where caller-written text sits in a compiled query.
 *
 * `query`: the ad-hoc query path, where the caller's text is the whole query
 * and compiles under its own `internal://query/<uuid>` URL. `span`: `/compile`
 * append scope, where the caller's text is appended to the model's in one
 * virtual file and starts at 0-based line `fromLine`; `savedUrl` is the saved
 * model file whose text fills the lines before it.
 */
export type CallerRegion =
   | { kind: "query"; text: string }
   | {
        kind: "span";
        url: string;
        fromLine: number;
        text: string;
        savedUrl?: string;
     };

/** A deterministic locator into a prepared query; see {@link locateCallerJoin}. */
export type CallerJoinPath = ReadonlyArray<string | number>;

/** A join field found by {@link collectCallerJoins}. */
export interface CallerJoin {
   join: IrStruct;
   alias: string;
   path: CallerJoinPath;
}

export type CallerJoinResolution =
   | {
        kind: "resolved";
        /** Every model-declared source whose gates the join must satisfy. */
        names: Set<string>;
        /**
         * The names the query boundary checks: a composite's own name rather
         * than its members, the same rule a composite run target gets.
         */
        boundaryNames: Set<string>;
        /** An author named query the join reads unmodified, which the boundary may curate. */
        curatedQuery?: string;
        composite: boolean;
        /**
         * Caller-declared sources the join reads, gated from their compiled
         * struct as a request-declared run target is, with the text chain as
         * the laundering proof.
         */
        callerSources: CallerSource[];
        /** Where the text chain the boundary needs could not be established. */
        boundaryUnprovenAt?: string;
     }
   | { kind: "unproven"; at: string };

/** A caller-declared `contents` entry a caller join reaches. */
export interface CallerSource {
   key: string;
   struct: IrStruct;
   chain: ReturnType<typeof derivationTerminals>;
}

/** Thrown for every "cannot tell"; callers turn it into a refusal. */
export class CallerJoinWalkError extends Error {}

/** Caller joins nested deeper than this are refused rather than walked. */
export const CALLER_JOIN_MAX_DEPTH = 16;
/** More caller joins than this in one query are refused rather than walked. */
const CALLER_JOIN_MAX_COUNT = 256;
/** Objects the completeness scan visits before it gives up and refuses. */
const IR_SCAN_MAX_NODES = 200_000;
/** Budget for one derivation-chain walk over caller text. */
const DERIVATION_CHAIN_MAX_NAMES = 64;
/** Depth bound for resolving a join's own nested structs. */
const RESOLVE_MAX_DEPTH = 8;

interface IrLocation {
   url?: string;
   range?: { start?: { line?: number } };
}

interface IrAnnotations {
   notes?: { text: string }[];
   blockNotes?: { text: string }[];
   inherits?: IrAnnotations;
}

/** The duck type of the IR this module reads; Malloy exports no such type. */
export interface IrStruct {
   type?: string;
   name?: string;
   as?: string;
   join?: string;
   sourceID?: string;
   /** On an inline `X extend { … }` of a query source: `X`'s sourceID. */
   extends?: string;
   annotations?: IrAnnotations;
   location?: IrLocation;
   fields?: IrStruct[];
   pipeline?: IrSegment[];
   sources?: IrStruct[];
   query?: IrQuery;
   filterList?: { code?: string }[];
}

interface IrSegment {
   extendSource?: IrStruct[];
   queryFields?: IrStruct[];
}

interface IrQuery {
   name?: string;
   location?: IrLocation;
   structRef?: IrStruct | string;
   pipeline?: IrSegment[];
   compositeResolvedSourceDef?: IrStruct;
}

export interface PreparedQueryIr {
   _query?: IrQuery;
   _modelDef?: ModelDef;
}

/** What only `Model` knows about the on-disk model. */
interface CallerJoinContext {
   /** The on-disk model declares a source by this name. */
   isModelSource(name: string): boolean;
   /** The name the on-disk model holds the source with this `sourceID` (declared as `name`) under. */
   modelSourceNameOf(sourceID: string, name: string): string | undefined;
   /** The on-disk model declares a named query by this name. */
   isModelQuery(name: string): boolean;
   /** The model source a named query runs against; `undefined` for any other name or an import-hop query. */
   modelQuerySource(name: string): string | undefined;
   /** The URLs of the on-disk model's own files: it and its imports. */
   authorUrls: ReadonlySet<string>;
   /**
    * Whether caller text can name the model source `name`: one on the
    * published surface (surface_view.ts). A text chain ends at such a name;
    * any other is the caller's own. Absent: every model source.
    */
   isCallerVisibleSource?(name: string): boolean;
}

/**
 * Whether `location` is inside caller-written text. Fails closed: a location
 * is the author's only when its URL is one of the on-disk model's own files
 * (or, for a `span`, a line above the caller's), so an unknown URL or a
 * missing location reads as the caller's.
 */
export function isCallerAuthored(
   location: IrLocation | undefined,
   region: CallerRegion,
   authorUrls: ReadonlySet<string>,
): boolean {
   const url = location?.url;
   if (url === undefined) return true;
   if (region.kind === "span" && url === region.url) {
      const line = location?.range?.start?.line;
      return !(typeof line === "number" && line < region.fromLine);
   }
   return !authorUrls.has(url);
}

/** A join to a source; a record or array is `join`-typed too and is not one. */
function isSourceJoin(field: IrStruct): boolean {
   return !!field.join && isSourceDef(field as never);
}

function aliasOf(field: IrStruct): string {
   return field.as ?? field.name ?? "";
}

function contentsStruct(
   modelDef: ModelDef | undefined,
   name: string,
): IrStruct | undefined {
   const entry = modelDef?.contents[name];
   return entry && isSourceDef(entry)
      ? (entry as unknown as IrStruct)
      : undefined;
}

/**
 * The aliases of the joins to a source that the model's source `name`
 * declares, read from its compiled definition. A record or array column is
 * not one. Empty when `name` is not a source in the model.
 */
export function declaredSourceJoinAliases(
   modelDef: ModelDef | undefined,
   name: string | undefined,
): Set<string> {
   const struct = name ? contentsStruct(modelDef, name) : undefined;
   return new Set((struct?.fields ?? []).filter(isSourceJoin).map(aliasOf));
}

/** The run target the walk starts from: `structRef`, name or object. */
function runTargetStruct(prepared: PreparedQueryIr): IrStruct | undefined {
   // A name must be a source in `contents`; an inline struct is taken as is.
   return resolveStructRefSource<IrStruct>(
      preparedQueryView(prepared).structRef,
      prepared._modelDef,
   );
}

/**
 * Every join written in caller text that the LIVE compiled query reaches, with
 * a path that finds the same join in a recompile of the same text.
 *
 * One walker runs at every level: a struct's fields and a pipeline stage's
 * `extendSource`, recursing through caller joins and caller-located turtles
 * (views, nests), a query source's own query, and a composite's members. Roots
 * are the run target, its `compositeResolvedSourceDef` (the struct SQL is
 * generated from), and the query's pipeline. An author join is not recursed
 * into, which keeps the author rule and keeps a deep author graph off the
 * depth bound. Throws {@link CallerJoinWalkError} past the depth or count
 * bound, for a join with no location, and when a completeness scan finds a
 * caller join the walk did not place.
 */
export function collectCallerJoins(
   prepared: PreparedQueryIr,
   region: CallerRegion,
   authorUrls: ReadonlySet<string>,
): CallerJoin[] {
   const query = prepared._query;
   if (!query) throw new CallerJoinWalkError("no compiled query to walk");
   const isCaller = (location: IrLocation | undefined) =>
      isCallerAuthored(location, region, authorUrls);
   const modelDef = prepared._modelDef;
   const found: CallerJoin[] = [];

   const record = (join: IrStruct, path: CallerJoinPath, depth: number) => {
      if (depth >= CALLER_JOIN_MAX_DEPTH) {
         throw new CallerJoinWalkError(
            "caller joins nest past the depth bound",
         );
      }
      if (found.length >= CALLER_JOIN_MAX_COUNT) {
         throw new CallerJoinWalkError("too many caller joins");
      }
      found.push({ join, alias: aliasOf(join), path });
      walkStruct(join, path, depth + 1);
   };

   const walkFields = (
      fields: IrStruct[] | undefined,
      path: CallerJoinPath,
      key: "fields" | "extendSource",
      depth: number,
      // A composite's field list is synthesized from its members, and its
      // joins carry no location; the members themselves are walked instead.
      synthesized: boolean,
   ): void => {
      for (const field of fields ?? []) {
         const fieldPath = [...path, key, aliasOf(field)];
         if (isSourceJoin(field)) {
            if (field.location?.url === undefined) {
               if (synthesized) continue;
               throw new CallerJoinWalkError("a join carries no location");
            }
            if (isCaller(field.location)) record(field, fieldPath, depth);
         } else if (field.type === "turtle" && isCaller(field.location)) {
            walkPipeline(field.pipeline, [...fieldPath, "pipeline"], depth);
         }
      }
   };

   const walkStruct = (
      struct: IrStruct,
      path: CallerJoinPath,
      depth: number,
   ): void => {
      const composite = struct.type === "composite";
      walkFields(struct.fields, path, "fields", depth, composite);
      if (composite) {
         for (const [i, member] of (struct.sources ?? []).entries()) {
            walkStruct(member, [...path, "sources", i], depth);
         }
      }
      if (struct.type === "query_source") {
         walkQuery(struct.query, [...path, "query"], depth);
      }
   };

   const walkQuery = (
      q: IrQuery | undefined,
      path: CallerJoinPath,
      depth: number,
   ): void => {
      if (!q) return;
      const ref = q.structRef;
      // A string names a `contents` entry; only a caller-declared one can hold
      // caller joins.
      const base =
         typeof ref === "string" ? contentsStruct(modelDef, ref) : ref;
      if (base && (typeof ref !== "string" || isCaller(base.location))) {
         walkStruct(base, [...path, "structRef"], depth);
      }
      if (q.compositeResolvedSourceDef) {
         walkStruct(q.compositeResolvedSourceDef, [...path, "resolved"], depth);
      }
      walkPipeline(q.pipeline, [...path, "pipeline"], depth);
   };

   const walkPipeline = (
      pipeline: IrSegment[] | undefined,
      path: CallerJoinPath,
      depth: number,
   ): void => {
      for (const [i, segment] of (pipeline ?? []).entries()) {
         walkFields(
            segment.extendSource,
            [...path, i],
            "extendSource",
            depth,
            false,
         );
         for (const field of segment.queryFields ?? []) {
            if (field.type === "turtle") {
               walkPipeline(
                  field.pipeline,
                  [...path, i, "queryFields", aliasOf(field), "pipeline"],
                  depth,
               );
            }
         }
      }
   };

   const target = runTargetStruct(prepared);
   if (target) walkStruct(target, ["target"], 0);
   const resolved = query.compositeResolvedSourceDef;
   if (resolved) {
      assertResolvedJoinsAccountedFor(resolved, target, isCaller);
      walkStruct(resolved, ["resolved"], 0);
   }
   walkPipeline(query.pipeline, ["pipeline"], 0);

   assertEveryCallerJoinPlaced(prepared, found, isCaller);
   return found;
}

/**
 * Malloy re-resolves a query touching a composite into
 * `compositeResolvedSourceDef`, and a join it copies there can lose its caller
 * location (a caller-joined composite reappears as its member, under the
 * member's file URL). So a join there that does not read as caller-written must
 * be one the declared run target also has; one with no counterpart cannot be
 * placed on either side of the line.
 */
function assertResolvedJoinsAccountedFor(
   resolved: IrStruct,
   target: IrStruct | undefined,
   isCaller: (location: IrLocation | undefined) => boolean,
): void {
   const declared = new Set(
      (target?.fields ?? []).filter(isSourceJoin).map((f) => aliasOf(f)),
   );
   for (const field of resolved.fields ?? []) {
      if (!isSourceJoin(field) || isCaller(field.location)) continue;
      if (!declared.has(aliasOf(field))) {
         throw new CallerJoinWalkError(
            "a resolved composite carries a join the declared source does not",
         );
      }
   }
}

/**
 * The walk above reads named places in the IR; this is the backstop for a
 * place it does not know. Scans the whole compiled query (the run target
 * included) and refuses if any caller-authored join object is not one the walk
 * recorded.
 */
function assertEveryCallerJoinPlaced(
   prepared: PreparedQueryIr,
   found: readonly CallerJoin[],
   isCaller: (location: IrLocation | undefined) => boolean,
): void {
   const placed = new Set<unknown>(found.map((f) => f.join));
   const seen = new Set<unknown>();
   let budget = IR_SCAN_MAX_NODES;
   const stack: unknown[] = [prepared._query, runTargetStruct(prepared)];
   const modelDef = prepared._modelDef;
   while (stack.length > 0) {
      const value = stack.pop();
      if (!value || typeof value !== "object" || seen.has(value)) continue;
      seen.add(value);
      if (--budget < 0) {
         throw new CallerJoinWalkError("compiled query too large to scan");
      }
      if (Array.isArray(value)) {
         for (const item of value) stack.push(item);
         continue;
      }
      const node = value as IrStruct & Record<string, unknown>;
      if (isSourceJoin(node)) {
         // Nothing caller-written sits beneath an author join.
         if (!isCaller(node.location)) continue;
         if (!placed.has(node)) {
            throw new CallerJoinWalkError(
               "a caller join sits where the walk does not look",
            );
         }
      }
      for (const [key, child] of Object.entries(node)) {
         // `outputStruct` is a stage's result schema, where a nest is a
         // `join`-typed record: nothing there reads a source.
         if (
            key === "location" ||
            key === "annotations" ||
            key === "outputStruct"
         ) {
            continue;
         }
         // A composite's fields are synthesized from its members, unlocated;
         // the members are scanned instead, as the walk does.
         if (key === "fields" && node.type === "composite") continue;
         // A caller-declared source named by string holds its joins in `contents`.
         if (key === "structRef" && typeof child === "string") {
            const named = contentsStruct(modelDef, child);
            if (named && isCaller(named.location)) stack.push(named);
            continue;
         }
         stack.push(child);
      }
   }
}

/**
 * Follow `start` through the caller's own `source:` / `query:` declarations to
 * model-declared names. `proven: false` for any name that is neither a model
 * source nor a declaration the scan could read, or past the name budget.
 */
export function derivationTerminals(
   start: string,
   basesOf: Map<string, Set<string>>,
   isModelSource: (name: string) => boolean,
   maxNames: number = DERIVATION_CHAIN_MAX_NAMES,
   modelQuerySource?: (name: string) => string | undefined,
   /** Whether a name a model named query runs against is a model source.
    *  That name is the model's, never the caller's text, and may be off the
    *  caller's surface (an exported query over a hidden source). Defaults to
    *  `isModelSource`. */
   isQueryBase: (name: string) => boolean = isModelSource,
): { proven: true; terminals: string[] } | { proven: false; at: string } {
   const seen = new Set<string>();
   const terminals: string[] = [];
   // `viaQuery`: reached through a model named query, so resolved against the
   // model rather than the caller's declarations.
   const worklist: { name: string; viaQuery: boolean }[] = [
      { name: start, viaQuery: false },
   ];
   for (let i = 0; i < worklist.length; i++) {
      const { name, viaQuery } = worklist[i];
      const key = `${viaQuery ? "q" : "t"}:${name}`;
      if (seen.has(key)) continue;
      seen.add(key);
      if (seen.size > maxNames) return { proven: false, at: name };
      // A model-declared source ends the branch; the author's own derivations
      // are not followed, which is the author rule.
      if (viaQuery ? isQueryBase(name) : isModelSource(name)) {
         terminals.push(name);
         continue;
      }
      // The caller's text never redefines a name the model's query reads.
      const bases = viaQuery ? undefined : basesOf.get(name);
      if (!bases || bases.size === 0) {
         // A model named query is no source key, so its gate lives on the source it runs against.
         const querySource = modelQuerySource?.(name);
         if (!querySource) return { proven: false, at: name };
         worklist.push({ name: querySource, viaQuery: true });
         continue;
      }
      for (const base of bases) worklist.push({ name: base, viaQuery: false });
   }
   return { proven: true, terminals };
}

/**
 * Resolve one caller join to every model-declared source name it reaches.
 *
 * Identity is by `sourceID` against the compiled `contents`, never by name and
 * never by parsing the id (a URL may contain `@`). A matched entry the caller
 * declared comes back as a {@link CallerSource}, to be gated from its compiled
 * struct; one the model declared must be a name the on-disk model declares. A
 * query-source join the caller wrote also resolves its base, while one the
 * model declares is anchored as itself (its gate entry already carries the
 * base's); a composite join resolves its own id AND every member. An inline
 * `extend` has no id of its own: it anchors on the source it extends, through
 * the caller's own aliases, and on the source whose gate note it carries. Only a join
 * that names nothing resolvable falls back to text: every base any
 * `ALIAS is BASE` spelling gives it must then prove out.
 */
export function resolveCallerJoin(
   callerJoin: CallerJoin,
   compiledModelDef: ModelDef,
   region: CallerRegion,
   context: CallerJoinContext,
): CallerJoinResolution {
   const names = new Set<string>();
   const boundaryNames = new Set<string>();
   const callerSources: CallerSource[] = [];
   let composite = false;
   let curatedQuery: string | undefined;
   let unprovenAt: string | undefined;
   let boundaryUnprovenAt: string | undefined;
   const isCaller = (location: IrLocation | undefined) =>
      isCallerAuthored(location, region, context.authorUrls);
   const text = regionMaps(region);

   const fail = (at: string): false => {
      unprovenAt ??= at;
      return false;
   };

   const add = (name: string, forBoundary: boolean) => {
      names.add(name);
      if (forBoundary) boundaryNames.add(name);
   };

   const chainOf = (start: string) =>
      derivationTerminals(
         start,
         text.derivations(),
         (name) =>
            context.isCallerVisibleSource?.(name) ??
            context.isModelSource(name),
         undefined,
         (name) => context.modelQuerySource(name),
      );

   // Keyed like the on-disk gate map: by the entry's own `as ?? name`. Says
   // how the key anchored: on a source the caller declared, on one the model
   // declares, or on a name that only a text chain reaches.
   type Anchor = "caller" | "model" | "chain";
   const byContentsKey = (
      key: string,
      forBoundary: boolean,
   ): Anchor | false => {
      const entry = contentsStruct(compiledModelDef, key);
      if (entry && isCaller(entry.location)) {
         // Gated from its struct by the caller; the boundary has only text.
         const chain = chainOf(key);
         callerSources.push({ key, struct: entry, chain });
         if (forBoundary) {
            if (chain.proven) {
               for (const name of chain.terminals) boundaryNames.add(name);
            } else {
               boundaryUnprovenAt ??= chain.at;
            }
         }
         return "caller";
      }
      const name = entry ? aliasOf(entry) : key;
      if (context.isModelSource(name)) {
         add(name, forBoundary);
         return "model";
      }
      if (entry) return fail(name);
      // A name no source entry holds, such as a caller `query:`.
      const chain = chainOf(key);
      if (!chain.proven) return fail(chain.at);
      for (const terminal of chain.terminals) add(terminal, forBoundary);
      return "chain";
   };

   // The author's query exactly as declared: a refinement keeps its name.
   const isUnmodifiedModelQuery = (q: IrQuery): boolean => {
      if (!q.name || !context.isModelQuery(q.name)) return false;
      const declared = compiledModelDef.contents[q.name] as
         | (IrQuery & { type?: string })
         | undefined;
      return (
         declared?.type === "query" &&
         !isCaller(declared.location) &&
         JSON.stringify(q.pipeline) === JSON.stringify(declared.pipeline)
      );
   };

   // The name the model holds a source off the namespace under, by its
   // sourceID (`name@url`) in one of the model's own files. By the whole id:
   // another file's source may have the same name and other gates. In a model
   // that reaches no gate the name is enough.
   const heldModelSource = (sourceID: string): string | undefined => {
      const parsed = parseSourceID(sourceID);
      return parsed && context.authorUrls.has(parsed.url)
         ? context.modelSourceNameOf(sourceID, parsed.name)
         : undefined;
   };

   const bySourceID = (
      sourceID: string,
      forBoundary: boolean,
   ): Anchor | false => {
      const keys = Object.entries(compiledModelDef.contents)
         .filter(
            ([, value]) =>
               isSourceDef(value) &&
               (value as unknown as IrStruct).sourceID === sourceID,
         )
         .map(([key]) => key);
      if (keys.length === 0) {
         // A source of the model's own files that is off the namespace
         // caller text compiles in (surface_view.ts): still the model's, and
         // decided as the source it is.
         const name = heldModelSource(sourceID);
         if (!name) return fail(sourceID);
         add(name, forBoundary);
         return "model";
      }
      let anchor: Anchor = "model";
      for (const key of keys) {
         const got = byContentsKey(key, forBoundary);
         if (!got) return false;
         if (got !== "model") anchor = got;
      }
      return anchor;
   };

   // Whether every `contents` entry carrying `sourceID` is one the on-disk
   // model declares: not the caller's, and a name the model declares. A
   // read-only probe, unlike `bySourceID`, which records what it resolves.
   const modelDeclaresSourceID = (sourceID: string): boolean => {
      const entries = Object.entries(compiledModelDef.contents).filter(
         ([, value]) =>
            isSourceDef(value) &&
            (value as unknown as IrStruct).sourceID === sourceID,
      );
      if (entries.length === 0) return !!heldModelSource(sourceID);
      return (
         entries.length > 0 &&
         entries.every(
            ([key, value]) =>
               !isCaller((value as unknown as IrStruct).location) &&
               context.isModelSource(
                  aliasOf(value as unknown as IrStruct) ?? key,
               ),
         )
      );
   };

   // Record the model sources the caller-declared source with this `sourceID`
   // is written over. By name alone, not as a `CallerSource`: the join is not
   // that source, and gating it from that struct over-denies. "none" when no
   // caller source has the id; false, failing closed, when a chain does not
   // prove out.
   const addCallerExtended = (
      sourceID: string,
      forBoundary: boolean,
   ): "added" | "none" | false => {
      let found: "added" | "none" = "none";
      for (const [key, value] of Object.entries(compiledModelDef.contents)) {
         if (!isSourceDef(value)) continue;
         const entry = value as unknown as IrStruct;
         if (entry.sourceID !== sourceID || !isCaller(entry.location)) continue;
         const chain = chainOf(key);
         if (!chain.proven) return fail(chain.at);
         for (const name of chain.terminals) add(name, forBoundary);
         found = "added";
      }
      return found;
   };

   // Record the model source whose gate `struct` carries. Malloy keeps a
   // source's notes on an inline `extend` of it, by reference, when it keeps
   // no other link, as for a composite. A gate no source here owns fails,
   // unless `gatedAbove`: the walk that decides the caller's source above
   // (`collectEntryPointGates`) has read this struct's gate already.
   const addGateNoteOwner = (
      struct: IrStruct,
      forBoundary: boolean,
      gatedAbove: boolean,
   ): boolean => {
      const gateNotes = nearestGateNotes(struct.annotations);
      if (gateNotes.length === 0) return true;
      for (const [key, value] of Object.entries(compiledModelDef.contents)) {
         if (!isSourceDef(value)) continue;
         const entry = value as unknown as IrStruct;
         if (isCaller(entry.location)) continue;
         const owned = nearestGateNotes(entry.annotations);
         if (sameNotes(owned, gateNotes)) {
            return !!byContentsKey(key, forBoundary);
         }
      }
      return gatedAbove || fail(callerJoin.alias);
   };

   // Whether `name`, read after an `is`, could be what a join or a source is
   // declared over: a name the model or the text declares, `compose(…)`, or
   // text the scan could not read. (Restricted mode refuses the other base,
   // `connection.table(…)`.) Anything else is a field or a function.
   const couldBeJoined = (name: string): boolean =>
      name === UNREADABLE_BASE ||
      name.toLowerCase() === "compose" ||
      Object.hasOwn(compiledModelDef.contents, name) ||
      context.isModelSource(name) ||
      context.isModelQuery(name) ||
      text.joins().has(name) ||
      text.isEdges().has(name);

   // Record every source the text leads to from the join's name; each must
   // prove out. A join may be renamed, and renamed to or from the name of a
   // source, so every `NAME is BASE` step is followed whether or not NAME is a
   // source as well: the join's own base is then always among those reached,
   // and a step that is not the join's only adds a source to prove. One step is
   // not followed: from a source's name to a name nothing here could join, which
   // is a field named after the source (`orders is count()`).
   const addTextBases = (forBoundary: boolean): boolean => {
      const join = callerJoin.join;
      const basesOf = (name: string) => [
         ...(text.joins().get(name) ?? []),
         ...(text.isEdges().get(name) ?? []),
      ];
      const gateNotes = nearestGateNotes(join.annotations);
      let noteOwned = gateNotes.length === 0;
      let proven = false;
      // A `Set` iterates what is added while it runs.
      const reached = new Set(basesOf(callerJoin.alias));
      for (const base of reached) {
         if (base === UNREADABLE_BASE) return fail(callerJoin.alias);
         const next = basesOf(base);
         const entry = contentsStruct(compiledModelDef, base);
         for (const name of next) {
            if (!entry || couldBeJoined(name)) reached.add(name);
         }
         if (!entry && join.type === "composite") {
            // `j is compose(a, b)`: its members are walked from the struct.
            // Any other name no source has is a field that shares the alias
            // (`j is j.units`): only a source can be a composite's base.
            if (base.toLowerCase() === "compose") proven = true;
            continue;
         }
         // A join's name, already followed.
         if (!entry && next.length > 0) continue;
         if (!byContentsKey(base, forBoundary)) return false;
         proven = true;
         noteOwned ||= sameNotes(
            nearestGateNotes(entry?.annotations),
            gateNotes,
         );
      }
      // The join carries a gate no source the text leads to has: misread.
      return (proven && noteOwned) || fail(callerJoin.alias);
   };

   const resolveStruct = (
      struct: IrStruct,
      isJoinItself: boolean,
      forBoundary: boolean,
      depth: number,
      gatedAbove = false,
      // Whether that walk also reads the members of `struct`, a composite. It
      // reads only the one Malloy resolved for a query over the composite. A
      // composite no query is over (`source: k is comp`) has none resolved, so
      // its members' gates are not read there, and must be found here.
      memberRead = false,
   ): boolean => {
      if (depth > RESOLVE_MAX_DEPTH) return fail(callerJoin.alias);
      let anchored = false;
      let declaredByModel = false;
      if (struct.sourceID) {
         const anchor = bySourceID(struct.sourceID, forBoundary);
         if (!anchor) return false;
         anchored = true;
         declaredByModel = anchor === "model";
         if (anchor === "caller") gatedAbove = true;
      } else {
         // An inline `X extend { … }` has no sourceID (Malloy strips it from
         // a modified source). When `X` was a query source or `sql_select`,
         // Malloy records what it extends; if the model declares that source,
         // the caller is entering it with additions: anchor and gate it as
         // that source (the additions are held by the graft). If the caller
         // declared `X`, what `X` is written over is gated, beside the base
         // walk below, which skips past it to the rows it reads.
         const extendsID = struct.extends;
         if (extendsID && modelDeclaresSourceID(extendsID)) {
            const anchor = bySourceID(extendsID, forBoundary);
            if (!anchor) return false;
            anchored = true;
            declaredByModel = anchor === "model";
         } else {
            const extended = extendsID
               ? addCallerExtended(extendsID, forBoundary)
               : "none";
            if (!extended) return false;
            // A source the request extends is one it can name. Below the join,
            // the author's own inline `extend` may be of a source the served
            // file does not import.
            if (extendsID && extended === "none" && isJoinItself) {
               return fail(extendsID);
            }
            // With no other link, the gate note. Every other shape without an
            // id fails closed below, or is anchored by the text of the join.
            if (
               extended === "none" &&
               (struct.type === "composite" ||
                  struct.type === "query_source") &&
               !addGateNoteOwner(struct, forBoundary, gatedAbove)
            ) {
               return false;
            }
            // A note on the join replaces the ones it inherits, and a
            // composite keeps no other link, so the join's text is read too.
            if (
               struct.type === "composite" &&
               isJoinItself &&
               !addTextBases(forBoundary)
            ) {
               return false;
            }
         }
      }
      if (struct.type === "composite") {
         composite = true;
         const members = struct.sources;
         if (!Array.isArray(members) || members.length === 0) {
            return fail(callerJoin.alias);
         }
         // Members answer to the boundary only when the composite has no
         // declared name of its own to be curated under.
         const membersForBoundary = forBoundary && !struct.sourceID;
         for (const member of members) {
            if (
               !resolveStruct(
                  member,
                  false,
                  membersForBoundary,
                  depth + 1,
                  gatedAbove && memberRead,
                  memberRead,
               )
            ) {
               return false;
            }
         }
         anchored = true;
      }
      if (struct.type === "query_source") {
         const q = struct.query;
         if (isJoinItself && q && isUnmodifiedModelQuery(q)) {
            curatedQuery = q.name;
         }
         // A query source the model declares is anchored as itself: its
         // on-disk gate entry already carries its base's gates (query-source
         // derivation is additive), and the boundary curates it by name. Its
         // base is walked only when the query source is the caller's, since
         // then nothing on disk vouches for what it reads. An author base may
         // be an inline `table(...) extend { … }` with no sourceID at all, and
         // walking it would fail closed on a legal declaration.
         if (!declaredByModel) {
            const ref = q?.structRef;
            if (typeof ref === "string") {
               if (!byContentsKey(ref, forBoundary)) return false;
            } else if (ref && typeof ref === "object") {
               const resolved = q?.compositeResolvedSourceDef;
               if (
                  !resolveStruct(
                     ref,
                     false,
                     forBoundary,
                     depth + 1,
                     gatedAbove,
                     !!resolved && resolved.type !== "composite",
                  )
               ) {
                  return false;
               }
            } else {
               return fail(callerJoin.alias);
            }
         }
         anchored = true;
      }
      if (anchored) return true;
      if (!isJoinItself) return fail(callerJoin.alias);
      return addTextBases(forBoundary);
   };

   if (!resolveStruct(callerJoin.join, true, true, 0)) {
      return { kind: "unproven", at: unprovenAt ?? callerJoin.alias };
   }
   return {
      kind: "resolved",
      names,
      boundaryNames,
      curatedQuery,
      composite,
      callerSources,
      boundaryUnprovenAt,
   };
}

/** The gate notes of the nearest level of `annotations` that has any. */
function nearestGateNotes(
   annotations: IrAnnotations | undefined,
): { text: string }[] {
   for (let level = annotations; level; level = level.inherits) {
      const gates = [
         ...(level.blockNotes ?? []),
         ...(level.notes ?? []),
      ].filter((note) => containsAuthorizeAnnotationTag([note.text]));
      if (gates.length > 0) return gates;
   }
   return [];
}

/** The same note objects, which Malloy copies by reference onto an extension. */
function sameNotes(a: { text: string }[], b: { text: string }[]): boolean {
   return a.length === b.length && a.every((note) => b.includes(note));
}

interface RegionMaps {
   derivations(): Map<string, Set<string>>;
   joins(): Map<string, Set<string>>;
   isEdges(): Map<string, Set<string>>;
}

const regionMapsCache = new WeakMap<CallerRegion, RegionMaps>();

/** The region's text maps, each built at most once however many joins read it. */
function regionMaps(region: CallerRegion): RegionMaps {
   let maps = regionMapsCache.get(region);
   if (!maps) {
      const once = <T>(build: () => T): (() => T) => {
         let value: T | undefined;
         return () => (value ??= build());
      };
      maps = {
         derivations: once(() => buildDerivationBaseMap(region.text)),
         joins: once(() => buildJoinBaseMap(region.text)),
         isEdges: once(() => buildIsEdgeMap(region.text)),
      };
      regionMapsCache.set(region, maps);
   }
   return maps;
}

/**
 * Find the join at `path` in a prepared query — the same join
 * {@link collectCallerJoins} recorded, in a recompile of the same text. A
 * `target` path starts where Malloy generates SQL from
 * (`compositeResolvedSourceDef ?? structRef`), so a graft is proven on the
 * struct that runs. `undefined` for anything that does not resolve uniquely.
 */
export function locateCallerJoin(
   prepared: PreparedQueryIr,
   path: CallerJoinPath,
): IrStruct | undefined {
   const query = prepared._query;
   const modelDef = prepared._modelDef;
   const resolve = (ref: IrStruct | string | undefined) =>
      typeof ref === "string" ? contentsStruct(modelDef, ref) : ref;
   const byAlias = (list: IrStruct[] | undefined, alias: unknown) => {
      const matches = (list ?? []).filter((f) => aliasOf(f) === alias);
      return matches.length === 1 ? matches[0] : undefined;
   };
   let node: unknown;
   if (path[0] === "target") {
      node = resolve(query?.compositeResolvedSourceDef ?? query?.structRef);
   } else if (path[0] === "resolved") {
      node = query?.compositeResolvedSourceDef;
   } else if (path[0] === "pipeline") {
      node = query?.pipeline;
   } else {
      return undefined;
   }
   let i = 1;
   while (i < path.length && node !== undefined && node !== null) {
      const step = path[i];
      if (typeof step === "number") {
         node = Array.isArray(node) ? node[step] : undefined;
         i += 1;
         continue;
      }
      const current = node as IrStruct & IrSegment & IrQuery;
      switch (step) {
         case "fields":
         case "extendSource":
         case "queryFields":
            node = byAlias(current[step], path[i + 1]);
            i += 2;
            break;
         case "pipeline":
         case "query":
         case "sources":
            node = current[step];
            i += 1;
            break;
         case "structRef":
            node = resolve(current.structRef);
            i += 1;
            break;
         case "resolved":
            node = current.compositeResolvedSourceDef;
            i += 1;
            break;
         default:
            return undefined;
      }
   }
   const found = node as IrStruct | undefined;
   return found && typeof found === "object" && isSourceJoin(found)
      ? found
      : undefined;
}
