// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The catalog the find, connect, judge engine searches: one package's
 * queryable surface as nodes (sources, fields, views, joins, named queries) and
 * the edges between them (contains, joins, extends, depends on, uses).
 *
 * It is built from what get_context's entity index already collects
 * (`PackageIndex.directEntities`, the join topology and the per-source
 * context), so hidden fields, deny-all sources and collapsed aliases are
 * handled exactly once, by collectEntities. The compiled model adds the three
 * things that list does not carry: which file defines a source (so a source
 * imported into five files is one source, not five), which source a source
 * extends, and which fields an expression reads.
 *
 * A source's identity is its name plus the file that DEFINES it, read from the
 * compiled `sourceID`. The entity index keys by (model path, source), so one
 * source imported by three files is three cards and its fields compete with
 * themselves; here it is one source with three model paths.
 */

import {
   packageFolderNamer,
   spelledAsImported,
} from "../../service/core/compile_root";
import { mkSourceID, parseSourceID } from "../../service/core/source_identity";
import { isSourceDef, type ModelDef } from "@malloydata/malloy";
import {
   isIndexNote,
   marksSecure,
} from "../../service/core/annotations/annotation_reader";
import { indexPolicyOf } from "../../service/core/annotations/index_note";
import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../../service/core/event_loop_yield";
import type { Relationship } from "@malloydata/malloy-interfaces";
import { compareText as comparePaths } from "../../compare_text";
import { forEachFieldPath } from "../../service/model/ir/array_query";
import {
   collectRecordMembers,
   entityDocs,
   enterJoin,
   fieldPathOf,
   type FieldType,
   MAX_RECORD_MEMBERS_PER_SOURCE,
   memberSegment,
   modelPathOfUrl,
   sourceContextKey,
} from "./package_entities";
import { entityId } from "../search/response";
import {
   type Entity,
   type JoinTopology,
   type PackageIndex,
   type SourceContextEntry,
   type SourceContextGiven,
} from "./types";
import {
   accessFilterTerms,
   isUnconditionalDenyAuthorize,
} from "../../service/governance/access_gates";
import { digest, sha256Hex } from "../../service/address/digest";
import { withModelsAlone } from "../../service/package/load_package";

type NodeKind = Entity["kind"];

/** One searchable thing in the catalog. */
export interface CatalogNode {
   /** Unique in the catalog: `kind:sourceKey:name`. */
   key: string;
   /** The wire id the response uses: `kind:source:name`. */
   id: string;
   kind: NodeKind;
   name: string;
   /** The owning source's name (a source node names itself). */
   source: string;
   /** The owning source's catalog key. */
   sourceKey: string;
   /** Every model file the node resolves in, codepoint order. */
   modelPaths: string[];
   /** Doc text only (see docOnlyText); safe to send to a model or an embedder. */
   doc: string;
   /** The response's description (may fall back to raw annotation lines). */
   displayDoc: string;
   /** "dbmeta" when the doc is the database's description (see Entity.docSource). */
   docSource?: "dbmeta";
   /** See Entity.docInheritedFrom. */
   docInheritedFrom?: string;
   dataType?: string;
   /** The authored expression, when the field has one. */
   code?: string;
   /** For a field of an inline-table join: the join path inside its source. */
   joinPath?: string;
   /**
    * For a field of a join (`joinPath`): the catalog key of the source the
    * join is made from, read from the compiled join's `sourceID` (or the
    * source it extends, for `join_one: x is s extend {...}`). Absent for a
    * raw table or SQL join, or a source outside the catalog.
    */
   joinedSourceKey?: string;
   relationship?: Relationship;
   /** See Entity.joinRelationship. */
   joinRelationship?: Relationship;
   aliases?: string[];
   /** Keys of the nodes this node's expression reads. */
   dependsOn: string[];
   /** For a view: keys of the fields its output names. */
   uses: string[];
   /**
    * A dimension tagged `#(index)`: its values may be indexed. On a joined
    * copy, set by the join walk (unservedCopies) when the joined field
    * carries the tag.
    */
   indexed: boolean;
   /**
    * A source's own `#(index)` dimension's `freshness.window=`, when it
    * declares one: how often a live-source index re-reads its values
    * (retrieval/index/value_refresh.ts).
    */
   indexWindow?: string;
   /**
    * On a joined copy the join walk reached: the field's reference, one
    * unquoted segment per join and per field name (`["species",
    * "species_name"]`). A join name that holds a dot stays one segment.
    */
   fieldPath?: string[];
   /**
    * On a joined copy: its join path passes a source whose gate denies every
    * caller. Its doc is blanked, and its values are never read
    * (values_index.ts).
    */
   passesDenyAll?: true;
   /** One entity per model path, in `modelPaths` order. */
   entities: Entity[];
}

/** One step a join takes from a source. */
export interface JoinHop {
   /** Catalog key of the source reached. */
   to: string;
   /** Join aliases from the root, root excluded. */
   path: string[];
   /** Widest relationship on the path. */
   fanout: Relationship;
}

export interface CatalogSource {
   key: string;
   name: string;
   modelPaths: string[];
   /** The model file that defines it. */
   definedIn: string;
   node: CatalogNode;
   /** The source it extends, when the compiled model says so and it is in the catalog. */
   extendsKey?: string;
   /**
    * An access gate (`#(authorize)`, `#(access_filter)`) or a secure given is
    * in force. Read from the file that defines the source: a gate is declared
    * with the source, and a source reads only givens its own file declares,
    * so a file that imports it and declares secure givens of its own does not
    * gate it. Only when the defining file is not served is every file's
    * answer combined, the safe side.
    */
   gated: boolean;
   /**
    * Set when every `#(access_filter)` term on the source is `column =
    * $GIVEN` over a scalar given, no given in scope is secure, and no source
    * it joins is locked or carries a secure given (partitionKeyOf): the gate
    * splits the rows by report or tenant rather than protecting them. The
    * value index reads the keys `retrieval.dimensionValues.givens` lists,
    * through the gate, and stores each value with its key; a search returns
    * only the values under the key the caller's givens name, as hosted
    * Credible does, and only to a caller its own `#(authorize)` admits
    * (hasAuthorize). Empty for a source whose only gate is `#(authorize)`.
    * Sorted by column.
    */
   partitionKey?: PartitionKey;
   /**
    * A hash of what decides the rows a read of this source sees: its compiled
    * definition (joins inlined) and the model's givens, with source locations,
    * the names Malloy draws for query sources, the inferred types of table
    * columns, and every note except a gate (`#(access_filter)`,
    * `#(authorize)`) left out. A doc edit leaves it unchanged; a change to a table, a `where:`, a
    * join, a dimension or a gate changes it. The value index reuses a stored
    * read only while it matches. A source that reads the package's own
    * `duckdb` connection also carries the digest of the version's data files,
    * because their rows are the version's: two versions with one definition
    * share a read only when those files are equal. Without that digest, or
    * when it may read a file the digest leaves out, it is
    * named by its file in the version's own folder, and shares none. Any other
    * source reads a database that no version owns, so its versions share.
    * Undefined when the model has no compiled
    * definition for the source, and for a source that holds no `#(index)`
    * dimension: nothing reads its values, and hashing is most of a build's
    * work.
    */
   readDefinition?: string;
   /**
    * The givens a read of this source can depend on: every given its
    * compiled definition (joins inlined, gates included) names, and the
    * givens their defaults name. The value index reads the source once per
    * combination of these, not of every given the config lists. Undefined
    * as {@link readDefinition} is.
    */
   readGivens?: string[];
   /**
    * The source carries an `#(authorize)` lock. Its stored values are
    * returned only to a caller whose givens pass the lock, checked at search
    * time with the same check a query runs (Model.assertAuthorized).
    */
   hasAuthorize?: boolean;
   /** Keys of every node the source owns, sources excluded, in walk order. */
   fields: string[];
}

type EdgeKind = "contains" | "joins" | "extends" | "depends" | "uses";

interface CatalogEdge {
   kind: EdgeKind;
   from: string;
   to: string;
   /** On a `joins` edge: the join aliases from `from`. */
   path?: string[];
}

/** What the build did, for the load log and the index-status endpoint. */
export interface CatalogReport {
   sources: number;
   nodes: Record<string, number>;
   edges: Record<EdgeKind, number>;
   /** Nodes that resolve in more than one model file (one node, several paths). */
   multiFileNodes: number;
   indexedDimensions: number;
   gatedSources: number;
   /** Field references an expression makes that resolve to no catalog node. */
   unresolvedReferences: number;
   /** Join paths the walk recorded, over every source. */
   joinPaths: number;
   /** Joins in the longest recorded path. */
   deepestJoinPath: number;
   /**
    * Paths the walk did not extend because they already had JOIN_WALK_MAX_HOPS
    * joins (or a source already had JOIN_WALK_MAX_PATHS paths). 0 means every
    * path of the join graph is recorded.
    */
   joinPathsCapped: number;
   /**
    * With `unservedCopies`: joined copies added for fields of unserved
    * sources (beyond what the entity index has), copies left out by the
    * per-field cap, and join paths the walk stopped at its guard.
    */
   unservedCopiesAdded: number;
   unservedCopiesCapped: number;
   unservedWalkCapped: number;
}

export interface Catalog {
   nodes: Map<string, CatalogNode>;
   sources: Map<string, CatalogSource>;
   edges: CatalogEdge[];
   /**
    * Joins out of each source, by source key: every path the join graph has
    * from it, at any depth up to JOIN_WALK_MAX_HOPS (see walkJoins). One
    * entry per path.
    */
   joins: Map<string, JoinHop[]>;
   /** Source key by sourceContextKey(modelPath, name), for mapping entities in. */
   sourceKeyByContext: Map<string, string>;
   report: CatalogReport;
}

/** The part of a compiled model the catalog reads. */
interface CatalogModel {
   modelPath: string;
   modelDef?: ModelDef;
   /** The model's SourceInfo list, for `#(index)` tags and view outputs. */
   sourceInfos: readonly unknown[];
}

/** The gate columns a source's values are split by, and the given naming each. */
/**
 * The columns a gate splits a source's rows by, with the given each is
 * compared to and that given's declared type (number, string, date,
 * timestamp or boolean), which decides how a key is written as text. Empty
 * for a source whose only gate is `#(authorize)`: its rows are not split.
 */
export type PartitionKey = ReadonlyArray<{
   column: string;
   given: string;
   type: string;
}>;

interface CatalogInput {
   /** The entity index's direct entities: no joined copy assembly would rebuild. */
   entities: readonly Entity[];
   topology: JoinTopology;
   /** Per (model path, source): whether a gate is in force. */
   gatedByContext: ReadonlyMap<string, boolean>;
   /** Per (model path, source): its partition key, when its gate has one. */
   partitionKeyByContext?: ReadonlyMap<string, PartitionKey>;
   /** Sources carrying an `#(authorize)` lock, by (model path, source). */
   authorizedByContext?: ReadonlySet<string>;
   /**
    * Sources whose gate denies every caller, by (model path, source),
    * exported or not: a copy whose join path passes one gets no doc and no
    * values (passesDenyAll).
    */
   denyAllSources?: ReadonlySet<string>;
   models: readonly CatalogModel[];
   /** The folder the package is served from (see {@link CatalogSource.readDefinition}). */
   packagePath?: string;
   /** The digest of the version's data files (`dataFilesDigest`), when one is known. */
   dataFiles?: string;
   /**
    * PROVISIONAL (`retrieval.fcj.unservedCopies`, 3 by default there), 0
    * when absent from this input. Above 0, a
    * field whose own source is not served (an unpublished source, or a raw
    * table or SQL join) gets a joined copy on each served source that reaches
    * it, at any depth up to JOIN_WALK_MAX_HOPS joins (JOIN_WALK_MAX_PATHS
    * join paths walked per source), at most this many copies per field,
    * shortest path first. The copies the entity index already has (two
    * joins deep) are kept and count toward that cap.
    */
   unservedCopies?: number;
}

/** Most joins in one path the join walk records. */
export const JOIN_WALK_MAX_HOPS = 8;
/** Most paths the join walk records from one source. */
export const JOIN_WALK_MAX_PATHS = 1_000;

function byText(a: string, b: string): number {
   return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * Every join path out of every source, walked over the join graph to any
 * depth: a path is one of the source's own joins, then one of the joins of
 * the source that join reaches, and so on. `recorded` holds what the compiled
 * model records per source: its own joins (paths of one join), plus nested
 * paths, which are kept as they are when the one-join walk cannot produce
 * them (their first join has no source to step through).
 *
 * A path never passes through a source twice. A join back to a source already
 * on the path (a source joined to itself, or a cycle) is recorded as the last
 * join of that path and not followed, so `manager` is a path and
 * `manager.manager` is not. A path stops at JOIN_WALK_MAX_HOPS joins, and a
 * source at JOIN_WALK_MAX_PATHS paths; `capped` counts the stops. Pure.
 */
export function walkJoins(recorded: ReadonlyMap<string, readonly JoinHop[]>): {
   joins: Map<string, JoinHop[]>;
   capped: number;
} {
   const edges = new Map<string, JoinHop[]>();
   for (const [from, hops] of recorded) {
      edges.set(
         from,
         hops
            .filter((h) => h.path.length === 1)
            .sort((a, b) => byText(a.path[0], b.path[0])),
      );
   }
   let capped = 0;
   const joins = new Map<string, JoinHop[]>();
   for (const root of recorded.keys()) {
      const out: JoinHop[] = [];
      const byPath = new Map<string, string>();
      let full = false;
      const visit = (
         at: string,
         path: readonly string[],
         onPath: ReadonlySet<string>,
         fanout: Relationship | undefined,
      ) => {
         for (const edge of edges.get(at) ?? []) {
            if (out.length >= JOIN_WALK_MAX_PATHS) {
               if (!full) capped += 1;
               full = true;
               return;
            }
            const next = [...path, edge.path[0]];
            // A `one` join keeps the fan-out so far; any other replaces it.
            const f: Relationship =
               fanout !== undefined && edge.fanout === "one"
                  ? fanout
                  : edge.fanout;
            out.push({ to: edge.to, path: next, fanout: f });
            byPath.set(next.join("."), edge.to);
            if (onPath.has(edge.to)) continue;
            if (next.length >= JOIN_WALK_MAX_HOPS) {
               if ((edges.get(edge.to) ?? []).length > 0) capped += 1;
               continue;
            }
            visit(edge.to, next, new Set([...onPath, edge.to]), f);
         }
      };
      visit(root, [], new Set([root]), undefined);
      for (const hop of recorded.get(root) ?? []) {
         const text = hop.path.join(".");
         if (byPath.has(text)) continue;
         if (
            hop.path.length > JOIN_WALK_MAX_HOPS ||
            out.length >= JOIN_WALK_MAX_PATHS
         ) {
            capped += 1;
            continue;
         }
         // The same rule: no source twice before the path's last join.
         const seen = new Set([root]);
         let repeats = false;
         for (let i = 1; i < hop.path.length && !repeats; i++) {
            const prefix = hop.path.slice(0, i).join(".");
            const via =
               byPath.get(prefix) ??
               recorded.get(root)?.find((h) => h.path.join(".") === prefix)?.to;
            if (via === undefined) continue;
            repeats = seen.has(via);
            seen.add(via);
         }
         if (repeats) continue;
         out.push({ to: hop.to, path: [...hop.path], fanout: hop.fanout });
         byPath.set(text, hop.to);
      }
      if (out.length > 0) joins.set(root, out);
   }
   return { joins, capped };
}

/** `name` or `as`, whichever the compiled entry is known by. */
function activeName(v: { name?: string; as?: string }): string | undefined {
   return v.as ?? v.name;
}

interface CompiledLocation {
   url?: string;
   range?: {
      start: { line: number; character: number };
      end: { line: number; character: number };
   };
}

interface CompiledNotes {
   blockNotes?: Array<{ text?: string; at?: CompiledLocation }>;
   inherits?: CompiledNotes;
}

interface CompiledField {
   name?: string;
   as?: string;
   e?: unknown;
   location?: CompiledLocation;
   /** Set on a join entry. */
   join?: string;
   sourceID?: string;
   extends?: string;
   fields?: CompiledField[];
}

interface CompiledSource {
   name?: string;
   as?: string;
   sourceID?: string;
   extends?: string;
   /** Set when the source is an unmodified reference (`source: a is b`). */
   referenceID?: string;
   location?: CompiledLocation;
   annotations?: CompiledNotes;
   fields?: CompiledField[];
   /** What the rows come from: `table`, `sql_select`, `query_source`, ... */
   type?: string;
   tablePath?: string;
   selectStr?: string;
   query?: unknown;
   connection?: string;
   /** Every `where:` in force, the parent's first (an extension adds to it). */
   filterList?: Array<{ code?: string }>;
   arguments?: unknown;
}

/** A location as one comparable string, or undefined when the compiler gave none. */
function locationKey(loc: CompiledLocation | undefined): string | undefined {
   if (!loc?.url || !loc.range) return undefined;
   const { start, end } = loc.range;
   return `${loc.url}#${start.line}:${start.character}-${end.line}:${end.character}`;
}

function compiledSource(
   modelDef: ModelDef | undefined,
   name: string,
): CompiledSource | undefined {
   const contents = (modelDef as { contents?: Record<string, unknown> })
      ?.contents;
   if (!contents) return undefined;
   return Object.values(contents).find(
      (c) => activeName(c as CompiledSource) === name,
   ) as CompiledSource | undefined;
}

/** Every block note of an annotation and of everything it inherits. */
function allNotes(
   notes: CompiledNotes | undefined,
   depth = 0,
): Array<{ text?: string; at?: CompiledLocation }> {
   if (!notes || depth > 32) return [];
   return [...(notes.blockNotes ?? []), ...allNotes(notes.inherits, depth + 1)];
}

function noteKey(note: { text?: string; at?: CompiledLocation }): string {
   return `${locationKey(note.at) ?? ""}\u0000${note.text ?? ""}`;
}

function sourceInfoAnnotations(
   model: CatalogModel | undefined,
   name: string,
): Array<string | { value: string }> | undefined {
   const info = model?.sourceInfos.find(
      (raw) => (raw as { name?: string }).name === name,
   ) as { annotations?: Array<string | { value: string }> } | undefined;
   return info?.annotations;
}

/**
 * The `#(doc)` lines an extension writes itself, or undefined when the source
 * extends nothing or its parent cannot be read (the doc then stands).
 *
 * The compiler keeps an extension's own notes apart from its parent's
 * (`blockNotes` and `inherits.blockNotes`) only when it has notes of its own.
 * An extension with none carries its parent's annotation unchanged, so its
 * `blockNotes` are the parent's and read as its own doc. A note is the
 * extension's own when the parent, or anything the parent inherits, does not
 * hold the same note at the same place.
 */
function ownNotesOf(
   modelDef: ModelDef | undefined,
   name: string,
): string[] | undefined {
   const compiled = compiledSource(modelDef, name);
   if (!compiled?.extends) return undefined;
   const contents = (modelDef as { contents?: Record<string, unknown> })
      ?.contents;
   const parent = Object.values(contents ?? {}).find(
      (c) => (c as CompiledSource).sourceID === compiled.extends,
   ) as CompiledSource | undefined;
   if (!parent) return undefined;
   const inherited = new Set(allNotes(parent.annotations).map(noteKey));
   return (compiled.annotations?.blockNotes ?? [])
      .filter((n) => !inherited.has(noteKey(n)))
      .map((n) => n.text ?? "")
      .filter(Boolean);
}

/**
 * By join path (`a`, `a.b`): the id of the source each compiled join is made
 * from, `name@url`. A join on a named source carries it as `sourceID`; a join
 * on `s extend {...}` names `s` in `extends`; a raw table or SQL join has
 * neither.
 */
function joinSourceIds(
   fields: CompiledField[] | undefined,
   prefix: readonly string[] = [],
   out = new Map<string, string>(),
): Map<string, string> {
   if (prefix.length >= 10) return out;
   for (const f of fields ?? []) {
      if (f.join === undefined) continue;
      const name = activeName(f);
      if (!name) continue;
      const path = [...prefix, name];
      const id = f.sourceID ?? f.extends;
      if (id) out.set(path.join("."), id);
      joinSourceIds(f.fields, path, out);
   }
   return out;
}

/** The catalog key of a source: its name and the file that defines it. */
function sourceKeyOf(name: string, definedIn: string): string {
   return mkSourceID(name, definedIn);
}

/** The catalog key of a node. */
export function nodeKeyOf(kind: string, sourceKey: string, name: string) {
   return `${kind}:${sourceKey}:${name}`;
}

/**
 * Every `{node: "field", path}` an expression tree reads, in walk order; one
 * inside an array query is re-rooted under its array.
 */
export function referencedPaths(e: unknown): string[][] {
   const out: string[][] = [];
   // `at` is a location, never an expression.
   forEachFieldPath(e, (path) => out.push(path), {
      skipKeys: REFERENCED_PATH_SKIPPED_KEYS,
      maxDepth: 64,
   });
   return out;
}

const REFERENCED_PATH_SKIPPED_KEYS = new Set(["at", "path"]);

/** The `freshness.window=` a field's `#(index)` declares, if any. */
function indexWindowOf(field: {
   annotations?: Array<string | { value: string }>;
}): string | undefined {
   const lines = (field.annotations ?? []).map((a) =>
      typeof a === "string" ? a : a.value,
   );
   return indexPolicyOf(lines)?.freshness?.window;
}

/** Whether a field's annotations carry an `#(index)` tag. */
function hasIndexTag(field: {
   annotations?: Array<string | { value: string }>;
}): boolean {
   return (field.annotations ?? []).some((a) =>
      isIndexNote(typeof a === "string" ? a : a.value),
   );
}

interface InfoField {
   kind?: string;
   name: string;
   annotations?: Array<string | { value: string }>;
   schema?: { fields?: InfoField[] };
   relationship?: Relationship;
   type?: FieldType;
}

/**
 * The joined copies `unservedCopies` adds: for each served source, every
 * dimension and measure its joins reach whose own source is not served, at
 * any depth up to JOIN_WALK_MAX_HOPS joins. A field's own source is the
 * source of the last join on its path that names one (`sourceID`, or the
 * source a `join_one: x is s extend {...}` extends); a raw table or SQL join
 * belongs to the source above it. A field of a served source is left out:
 * it is found once, on its own source, and box 4 offers it through the
 * join (search/group.ts).
 *
 * Each field gets at most `cap` copies over all served sources, shortest
 * path first (then source key, then path). The copies the catalog already
 * holds (the entity index's, two joins deep) are kept and count first. The
 * walk records at most JOIN_WALK_MAX_PATHS join paths per served source.
 *
 * `reached` lists every copy the walk found, added or already held, with
 * its path, whether the joined field is `#(index)`, and whether the path
 * passes a deny-all source (`locked`), so catalogSteps marks a copy from
 * the same walk that made it.
 */
function unservedCopies(args: {
   models: readonly CatalogModel[];
   modelPaths: readonly string[];
   sourceKeyByContext: ReadonlyMap<string, string>;
   sources: ReadonlyMap<string, CatalogSource>;
   hasNode: (kind: string, sourceKey: string, name: string) => boolean;
   cap: number;
   denyAllSources?: ReadonlySet<string>;
}): {
   added: Array<{ entity: Entity; sourceKey: string }>;
   capped: number;
   walkCapped: number;
   /** Every copy the walk reached, added or already held, for the caller to mark. */
   reached: Array<{
      kind: string;
      sourceKey: string;
      field: string;
      indexed: boolean;
      locked: boolean;
      fieldPath: string[];
   }>;
} {
   const { modelPaths, sources, hasNode, cap } = args;
   const keyOfId = (id: string | undefined) => {
      const parsed = parseSourceID(id);
      const at = parsed ? modelPathOfUrl(parsed.url, modelPaths) : undefined;
      return parsed && at !== undefined
         ? sourceKeyOf(parsed.name, at)
         : undefined;
   };
   const isDropped = (id: string | undefined) => {
      const parsed = parseSourceID(id);
      const at = parsed ? modelPathOfUrl(parsed.url, modelPaths) : undefined;
      return (
         parsed !== undefined &&
         at !== undefined &&
         (args.denyAllSources?.has(sourceContextKey(at, parsed.name)) ?? false)
      );
   };
   interface Found {
      field: string;
      identity: string;
      sourceKey: string;
      entity: Entity;
      exists: boolean;
      depth: number;
      /** The joined field carries `#(index)`. */
      indexed: boolean;
      /** The path passes a deny-all source. */
      locked: boolean;
      fieldPath: string[];
   }
   const found: Found[] = [];
   let walkCapped = 0;
   const walked = new Set<string>();
   for (const model of args.models) {
      for (const raw of model.sourceInfos) {
         const info = raw as {
            name?: string;
            schema?: { fields?: InfoField[] };
         };
         if (!info.name) continue;
         const sourceKey = args.sourceKeyByContext.get(
            sourceContextKey(model.modelPath, info.name),
         );
         if (!sourceKey || walked.has(sourceKey)) continue;
         walked.add(sourceKey);
         const sourceName = sources.get(sourceKey)?.name ?? info.name;
         let paths = 0;
         // Record members this source's unserved copies may still add.
         const memberBudget = { left: MAX_RECORD_MEMBERS_PER_SOURCE };
         const visit = (
            fields: readonly InfoField[],
            compiled: readonly CompiledField[] | undefined,
            path: readonly string[],
            fanout: Relationship,
            /** The id of the source the fields belong to, and the raw joins below it. */
            owner: string,
            rest: readonly string[],
            /** Whether the path passes through a deny-all source. */
            locked: boolean,
         ) => {
            for (const f of fields) {
               if (f.kind === "join") {
                  if (path.length >= JOIN_WALK_MAX_HOPS) {
                     walkCapped += 1;
                     continue;
                  }
                  if (paths >= JOIN_WALK_MAX_PATHS) {
                     walkCapped += 1;
                     return;
                  }
                  paths += 1;
                  const entry = compiled?.find(
                     (c) => c.join !== undefined && activeName(c) === f.name,
                  );
                  const id = entry?.sourceID ?? entry?.extends;
                  const next =
                     path.length === 0
                        ? { joinPath: f.name, fanout: f.relationship ?? "one" }
                        : enterJoin(
                             { name: f.name, relationship: f.relationship },
                             { joinPath: path.join("."), fanout },
                          );
                  visit(
                     f.schema?.fields ?? [],
                     entry?.fields,
                     [...path, f.name],
                     next.fanout,
                     id ?? owner,
                     id ? [] : [...rest, f.name],
                     locked || isDropped(id),
                  );
                  continue;
               }
               if (f.kind !== "dimension" && f.kind !== "measure") continue;
               if (path.length === 0) continue;
               const ownerKey = keyOfId(owner);
               // A field of a served source is found on that source (or was
               // folded there into another spelling of the same column).
               if (
                  rest.length === 0 &&
                  ownerKey !== undefined &&
                  sources.has(ownerKey)
               ) {
                  continue;
               }
               const joinPath = path.join(".");
               const name = `${joinPath}.${f.name}`;
               const dataType = f.type?.kind?.replace(/_type$/, "");
               found.push({
                  field: name,
                  identity: [owner, ...rest, f.kind, f.name].join("\u0000"),
                  sourceKey,
                  exists: hasNode(f.kind, sourceKey, name),
                  depth: path.length,
                  indexed: f.kind === "dimension" && hasIndexTag(f),
                  locked,
                  fieldPath: [...path, f.name],
                  entity: {
                     id: `unserved:${sourceKey}:${name}`,
                     kind: f.kind,
                     name,
                     source: sourceName,
                     modelPath: model.modelPath,
                     ...(locked
                        ? { doc: "", embedDoc: "" }
                        : entityDocs(f.annotations)),
                     joinPath,
                     relationship: fanout,
                     ...(dataType ? { dataType } : {}),
                  } as Entity,
               });
               // A record's members, as the entity index walks them on a
               // joined source (collectRecordMembers): `customer.profile.tier`.
               if (f.kind !== "dimension") continue;
               const members: Entity[] = [];
               collectRecordMembers({
                  type: f.type,
                  path: `${joinPath}.${memberSegment(f.name)}`,
                  recordPath: memberSegment(f.name),
                  joinPath,
                  sourceName,
                  modelPath: model.modelPath,
                  fanout,
                  depth: 1,
                  nextId: () => "",
                  out: members,
                  budget: memberBudget,
               });
               for (const m of members) {
                  m.id = `unserved:${sourceKey}:${m.name}`;
                  if (locked) {
                     m.doc = "";
                     m.embedDoc = "";
                     delete m.docSource;
                  }
                  const field = m.name.slice(joinPath.length + 1);
                  found.push({
                     field: m.name,
                     identity: [owner, ...rest, m.kind, field].join("\u0000"),
                     sourceKey,
                     exists: hasNode(m.kind, sourceKey, m.name),
                     depth: path.length,
                     indexed: false,
                     locked,
                     fieldPath: [
                        ...path,
                        ...fieldPathOf({
                           name: field,
                           recordPath: m.recordPath,
                        }),
                     ],
                     entity: m,
                  });
               }
            }
         };
         visit(
            info.schema?.fields ?? [],
            compiledSource(model.modelDef, info.name)?.fields,
            [],
            "one",
            sourceKey,
            [],
            false,
         );
      }
   }
   const byIdentity = new Map<string, Found[]>();
   for (const x of found) {
      const list = byIdentity.get(x.identity) ?? [];
      list.push(x);
      byIdentity.set(x.identity, list);
   }
   const added: Array<{ entity: Entity; sourceKey: string }> = [];
   let capped = 0;
   // A cap of 0 adds nothing: the walk then only marks the copies the
   // entity index already holds.
   for (const list of cap > 0 ? byIdentity.values() : []) {
      list.sort(
         (a, b) =>
            a.depth - b.depth ||
            byText(a.sourceKey, b.sourceKey) ||
            byText(a.field, b.field),
      );
      let count = list.filter((x) => x.exists).length;
      for (const x of list) {
         if (x.exists) continue;
         if (count >= cap) {
            capped += 1;
            continue;
         }
         count += 1;
         added.push({ entity: x.entity, sourceKey: x.sourceKey });
      }
   }
   const reached = found.map((x) => ({
      kind: x.entity.kind,
      sourceKey: x.sourceKey,
      field: x.field,
      indexed: x.indexed,
      locked: x.locked,
      fieldPath: x.fieldPath,
   }));
   return { added, capped, walkCapped: cap > 0 ? walkCapped : 0, reached };
}

/**
 * Build the catalog, stopping after each entity so that the caller can pause.
 * Pure over its input: no I/O, so every rule is testable against a compiled
 * fixture.
 */
function* catalogSteps(input: CatalogInput): Generator<void, Catalog> {
   const modelPaths = input.models.map((m) => m.modelPath);
   const modelByPath = new Map(input.models.map((m) => [m.modelPath, m]));
   const sourceKeyByContext = new Map<string, string>();
   const sources = new Map<string, CatalogSource>();
   const nodes = new Map<string, CatalogNode>();
   const edges: CatalogEdge[] = [];

   // 1. Sources, keyed by where they are defined.
   const definitionOf = (modelPath: string, name: string) => {
      const compiled = compiledSource(
         modelByPath.get(modelPath)?.modelDef,
         name,
      );
      const id = parseSourceID(compiled?.sourceID);
      const definedIn =
         (id && id.name === name
            ? modelPathOfUrl(id.url, modelPaths)
            : undefined) ?? modelPath;
      // The parent is keyed the way the source is: by the file that defines
      // it, or, when that file is not published (an index.malloy package),
      // by the file serving it here. A key no source has records no edge.
      const parent = parseSourceID(compiled?.extends);
      return {
         definedIn,
         extendsKey: parent
            ? sourceKeyOf(
                 parent.name,
                 modelPathOfUrl(parent.url, modelPaths) ?? modelPath,
              )
            : undefined,
      };
   };
   const extendsOf = new Map<string, string>();
   /** Sources whose `gated` came from the file that defines them. */
   const gatedByDefinition = new Set<string>();
   for (const e of input.entities) {
      yield;
      if (e.kind !== "source") continue;
      const { definedIn, extendsKey } = definitionOf(e.modelPath, e.name);
      const key = sourceKeyOf(e.name, definedIn);
      sourceKeyByContext.set(sourceContextKey(e.modelPath, e.name), key);
      const gated =
         input.gatedByContext.get(sourceContextKey(e.modelPath, e.name)) ??
         false;
      const partitionKey = gated
         ? input.partitionKeyByContext?.get(
              sourceContextKey(e.modelPath, e.name),
           )
         : undefined;
      const existing = sources.get(key);
      if (existing) {
         existing.modelPaths.push(e.modelPath);
         existing.node.modelPaths.push(e.modelPath);
         existing.node.entities.push(e);
         if (e.modelPath === definedIn) {
            existing.gated = gated;
            setPartitionKey(existing, partitionKey);
            gatedByDefinition.add(key);
         } else if (!gatedByDefinition.has(key)) {
            // Files that disagree on the key keep none: the safe side.
            const agreed = !existing.gated
               ? partitionKey
               : !gated
                 ? existing.partitionKey
                 : samePartitionKey(existing.partitionKey, partitionKey)
                   ? partitionKey
                   : undefined;
            existing.gated ||= gated;
            setPartitionKey(existing, agreed);
         }
         continue;
      }
      if (e.modelPath === definedIn) gatedByDefinition.add(key);
      if (extendsKey) extendsOf.set(key, extendsKey);
      // An extension's doc is the notes it writes, never its parent's; with
      // none, its table's `#(dbmeta)` description.
      const model = modelByPath.get(e.modelPath);
      const own = ownNotesOf(model?.modelDef, e.name);
      const ownDocs = own
         ? entityDocs(own, sourceInfoAnnotations(model, e.name))
         : undefined;
      const node: CatalogNode = {
         key: nodeKeyOf("source", key, e.name),
         id: entityId("source", e.name, e.name),
         kind: "source",
         name: e.name,
         source: e.name,
         sourceKey: key,
         modelPaths: [e.modelPath],
         doc: ownDocs ? ownDocs.embedDoc : e.embedDoc,
         displayDoc: ownDocs ? ownDocs.doc : e.doc,
         ...((ownDocs ?? e).docSource ? { docSource: "dbmeta" as const } : {}),
         dependsOn: [],
         uses: [],
         indexed: false,
         entities: [e],
      };
      const hasAuthorize =
         input.authorizedByContext?.has(
            sourceContextKey(e.modelPath, e.name),
         ) ?? false;
      sources.set(key, {
         key,
         name: e.name,
         modelPaths: [e.modelPath],
         definedIn,
         node,
         gated,
         ...(partitionKey ? { partitionKey } : {}),
         ...(hasAuthorize ? { hasAuthorize } : {}),
         fields: [],
      });
      nodes.set(node.key, node);
   }
   for (const [child, parent] of extendsOf) {
      const source = sources.get(child);
      if (source && sources.has(parent) && parent !== child) {
         source.extendsKey = parent;
         edges.push({ kind: "extends", from: child, to: parent });
      }
   }

   // 2. Fields, views, joins and queries, one node per (kind, source, name).
   const addEntityNode = (e: Entity, sourceKey: string) => {
      const key = nodeKeyOf(e.kind, sourceKey, e.name);
      const existing = nodes.get(key);
      if (existing) {
         if (!existing.modelPaths.includes(e.modelPath)) {
            existing.modelPaths.push(e.modelPath);
            existing.entities.push(e);
         }
         return;
      }
      const node: CatalogNode = {
         key,
         id: entityId(e.kind, e.source ?? "", e.name),
         kind: e.kind,
         name: e.name,
         source: e.source ?? "",
         sourceKey,
         modelPaths: [e.modelPath],
         doc: e.embedDoc,
         displayDoc: e.doc,
         ...(e.docSource ? { docSource: e.docSource } : {}),
         ...(e.docInheritedFrom
            ? { docInheritedFrom: e.docInheritedFrom }
            : {}),
         ...(e.dataType ? { dataType: e.dataType } : {}),
         ...(e.code ? { code: e.code } : {}),
         ...(e.joinPath ? { joinPath: e.joinPath } : {}),
         ...(e.relationship ? { relationship: e.relationship } : {}),
         ...(e.joinRelationship
            ? { joinRelationship: e.joinRelationship }
            : {}),
         ...(e.aliases ? { aliases: e.aliases } : {}),
         dependsOn: [],
         uses: [],
         indexed: false,
         entities: [e],
      };
      nodes.set(key, node);
      sources.get(sourceKey)?.fields.push(key);
      edges.push({ kind: "contains", from: sourceKey, to: key });
   };
   for (const e of input.entities) {
      yield;
      if (e.kind === "source" || !e.source) continue;
      const sourceKey = sourceKeyByContext.get(
         sourceContextKey(e.modelPath, e.source),
      );
      if (sourceKey) addEntityNode(e, sourceKey);
   }

   // 2b. With `unservedCopies` above 0: joined copies of fields whose own
   // source is not served, at any depth the join walk allows. The entity
   // index stops at two joins. The walk runs at any cap: it also marks each
   // copy, added here or held by the entity index, with its path, whether the
   // joined field is `#(index)`, and whether the path passes a deny-all
   // source.
   const unserved = unservedCopies({
      models: input.models,
      modelPaths,
      sourceKeyByContext,
      sources,
      hasNode: (kind, sourceKey, name) =>
         nodes.has(nodeKeyOf(kind, sourceKey, name)),
      cap: input.unservedCopies ?? 0,
      denyAllSources: input.denyAllSources,
   });
   for (const { entity, sourceKey } of unserved.added) {
      yield;
      addEntityNode(entity, sourceKey);
   }
   for (const copy of unserved.reached) {
      yield;
      const node = nodes.get(nodeKeyOf(copy.kind, copy.sourceKey, copy.field));
      if (!node) continue;
      node.fieldPath = copy.fieldPath;
      if (copy.indexed) node.indexed = true;
      if (!copy.locked) continue;
      // A copy the entity index already holds carries the field's doc: blank
      // it as the walk blanks the copies it adds, so no doc text through a
      // deny-all source reaches the judge or the embedding provider.
      node.passesDenyAll = true;
      node.doc = "";
      node.displayDoc = "";
      delete node.docSource;
      delete node.docInheritedFrom;
      node.entities = node.entities.map((e) => {
         const blank: Entity = { ...e, doc: "", embedDoc: "" };
         delete blank.docSource;
         delete blank.docInheritedFrom;
         return blank;
      });
   }
   for (const node of nodes.values()) {
      yield;
      node.modelPaths.sort(comparePaths);
      node.entities.sort((a, b) => comparePaths(a.modelPath, b.modelPath));
   }
   for (const source of sources.values()) source.modelPaths.sort(comparePaths);

   // 3. Joins out of each source, from the entity index's topology. Walked to every
   // depth in step 4b, once step 4 has added what only the compiled model has.
   let joins = new Map<string, JoinHop[]>();
   for (const [root, reaches] of input.topology) {
      const from = sourceKeyByContext.get(root);
      if (!from) continue;
      const hops = joins.get(from) ?? [];
      for (const reach of reaches) {
         const to = sourceKeyOf(reach.targetSource, reach.targetModelPath);
         if (!sources.has(to)) continue;
         const pathText = reach.path.join(".");
         if (hops.some((h) => h.path.join(".") === pathText)) continue;
         hops.push({ to, path: [...reach.path], fanout: reach.fanout });
      }
      if (hops.length === 0) continue;
      joins.set(from, hops);
   }
   for (const [from, hops] of joins) {
      for (const hop of hops) {
         if (hop.path.length === 1) {
            edges.push({ kind: "joins", from, to: hop.to, path: hop.path });
         }
      }
   }

   // 4. Tags, view outputs and expression references, from the compiled model.
   let unresolved = 0;
   const fieldNode = (sourceKey: string, name: string) =>
      nodes.get(nodeKeyOf("dimension", sourceKey, name)) ??
      nodes.get(nodeKeyOf("measure", sourceKey, name));
   const resolvePath = (
      sourceKey: string,
      path: string[],
   ): CatalogNode | undefined => {
      if (path.length === 1) return fieldNode(sourceKey, path[0]);
      // An inline-table join's field lives on the source under its dotted name.
      const dotted = fieldNode(sourceKey, path.join("."));
      if (dotted) return dotted;
      const via = path.slice(0, -1).join(".");
      const hop = joins.get(sourceKey)?.find((h) => h.path.join(".") === via);
      return hop ? fieldNode(hop.to, path[path.length - 1]) : undefined;
   };
   const seenSource = new Set<string>();
   for (const model of input.models) {
      for (const raw of model.sourceInfos) {
         const info = raw as {
            name?: string;
            schema?: { fields?: InfoField[] };
         };
         if (!info.name) continue;
         const sourceKey = sourceKeyByContext.get(
            sourceContextKey(model.modelPath, info.name),
         );
         if (!sourceKey || seenSource.has(sourceKey)) continue;
         seenSource.add(sourceKey);
         for (const field of info.schema?.fields ?? []) {
            // A source's own fields only: a joined copy is marked by the
            // join walk (2b).
            if (field.kind === "dimension" && hasIndexTag(field)) {
               const node = nodes.get(
                  nodeKeyOf("dimension", sourceKey, field.name),
               );
               if (node) {
                  node.indexed = true;
                  const window = indexWindowOf(field);
                  if (window !== undefined) node.indexWindow = window;
               }
            }
            if (field.kind === "view") {
               const view = nodes.get(nodeKeyOf("view", sourceKey, field.name));
               if (!view) continue;
               for (const out of field.schema?.fields ?? []) {
                  const used = fieldNode(sourceKey, out.name);
                  if (used && !view.uses.includes(used.key)) {
                     view.uses.push(used.key);
                     edges.push({ kind: "uses", from: view.key, to: used.key });
                  }
               }
            }
         }
         const compiled = compiledSource(model.modelDef, info.name);
         const joinIds = joinSourceIds(compiled?.fields);
         for (const key of sources.get(sourceKey)?.fields ?? []) {
            yield;
            const node = nodes.get(key)!;
            const id = parseSourceID(
               node.joinPath ? joinIds.get(node.joinPath) : undefined,
            );
            const at = id ? modelPathOfUrl(id.url, modelPaths) : undefined;
            const joined =
               id && at !== undefined ? sourceKeyOf(id.name, at) : undefined;
            if (joined && sources.has(joined) && joined !== sourceKey) {
               node.joinedSourceKey = joined;
            }
         }
         for (const f of compiled?.fields ?? []) {
            yield;
            const name = activeName(f);
            if (!name) continue;
            if (!f.e) continue;
            const node = fieldNode(sourceKey, name);
            if (!node) continue;
            for (const path of referencedPaths(f.e)) {
               const target = resolvePath(sourceKey, path);
               if (!target) {
                  unresolved += 1;
                  continue;
               }
               if (
                  target.key === node.key ||
                  node.dependsOn.includes(target.key)
               ) {
                  continue;
               }
               node.dependsOn.push(target.key);
               edges.push({ kind: "depends", from: node.key, to: target.key });
            }
         }
      }
   }

   // 4. Every path of the join graph, at any depth.
   const walked = walkJoins(joins);
   joins = walked.joins;

   const nodeCounts: Record<string, number> = {};
   for (const n of nodes.values())
      nodeCounts[n.kind] = (nodeCounts[n.kind] ?? 0) + 1;
   const edgeCounts: Record<EdgeKind, number> = {
      contains: 0,
      joins: 0,
      extends: 0,
      depends: 0,
      uses: 0,
   };
   for (const e of edges) edgeCounts[e.kind] += 1;
   const allPaths = [...joins.values()].flat();
   return {
      nodes,
      sources,
      edges,
      joins,
      sourceKeyByContext,
      report: {
         sources: sources.size,
         nodes: nodeCounts,
         edges: edgeCounts,
         multiFileNodes: [...nodes.values()].filter(
            (n) => n.modelPaths.length > 1,
         ).length,
         indexedDimensions: [...nodes.values()].filter((n) => n.indexed).length,
         gatedSources: [...sources.values()].filter((s) => s.gated).length,
         unresolvedReferences: unresolved,
         joinPaths: allPaths.length,
         deepestJoinPath: allPaths.reduce(
            (n, h) => Math.max(n, h.path.length),
            0,
         ),
         joinPathsCapped: walked.capped,
         unservedCopiesAdded: unserved.added.length,
         unservedCopiesCapped: unserved.capped,
         unservedWalkCapped: unserved.walkCapped,
      },
   };
}

/**
 * The catalog, and what a read of each indexed source's values
 * depends on. Only of those: a compiled source holds a copy of every source
 * it joins, so looking through one takes milliseconds, and hundreds of them
 * in a chain of joins. The event loop gets a turn between two sources and
 * between two of the copies that one holds.
 */
export async function buildReadableCatalog(
   input: CatalogInput,
): Promise<Catalog> {
   const yielder = createEventLoopYielder();
   const steps = catalogSteps(input);
   let step = steps.next();
   while (!step.done) {
      await yielder.maybeYield();
      step = steps.next();
   }
   const catalog = step.value;
   const modelDefs = new Map(
      input.models.map((m) => [m.modelPath, m.modelDef]),
   );
   const indexed = new Set(
      [...catalog.nodes.values()].flatMap((n) =>
         n.indexed ? [n.sourceKey] : [],
      ),
   );
   for (const key of indexed) {
      const source = catalog.sources.get(key);
      if (!source) continue;
      await yielder.maybeYield();
      // The first file that lists it, whose compiled model describes it.
      const modelPath = source.modelPaths[0];
      const modelDef = modelDefs.get(modelPath);
      const readDefinition = await readDefinitionOf(
         modelDef,
         source.name,
         input.packagePath === undefined
            ? undefined
            : {
                 packagePath: input.packagePath,
                 modelPath,
                 dataFiles: input.dataFiles,
              },
         yielder,
      );
      const readGivens = await readGivensOf(modelDef, source.name, yielder);
      if (readDefinition) source.readDefinition = readDefinition;
      if (readGivens) source.readGivens = readGivens;
   }
   return catalog;
}

/** What the catalog reads of a model: a spec's stand-in has only what it needs. */
interface ReadModel {
   getModelDef?: () => ModelDef | undefined;
   getSourceInfos?: () => unknown[] | undefined;
   getSources?: (includeHidden?: boolean) =>
      | Array<{
           name?: string;
           authorize?: string[];
           accessFilter?: string[];
        }>
      | undefined;
}

/**
 * What `run` makes of the catalog input for a served package: the entity
 * index's entities and topology plus each model's compiled IR and SourceInfo.
 * The models are read only inside `run`; the entities may be of an earlier load
 * of the same text.
 */
export async function withCatalogInput<R>(
   pkgIndex: PackageIndex,
   run: (input: CatalogInput) => R | Promise<R>,
): Promise<R> {
   const { pkg } = pkgIndex;
   const paths = (await pkg.listModels())
      .flatMap((m) => (m.path ? [m.path] : []))
      .sort(comparePaths);
   return withModelsAlone(pkg, paths, (models) =>
      run(
         catalogInputOf(
            pkgIndex,
            paths.flatMap((modelPath, i) => {
               const model: ReadModel | undefined = models[i];
               return model ? [{ modelPath, model }] : [];
            }),
            pkg.getPackagePath?.(),
            pkg.versionDataFiles?.(),
         ),
      ),
   );
}

function catalogInputOf(
   pkgIndex: PackageIndex,
   read: readonly { modelPath: string; model: ReadModel }[],
   packagePath: string | undefined,
   dataFiles: string | undefined,
): CatalogInput {
   const models: CatalogModel[] = [];
   // Every deny-all source, exported or not. `pkgIndex.droppedSources` lists
   // only the exported ones, because discovery reads it; a source the file
   // does not export is still joined and read through the source that joins
   // it. A source's gates here are its effective ones: an extension that
   // declares its own gate is judged by that gate, one that declares none by
   // its base's.
   const denyAllSources = new Set<string>();
   for (const { modelPath, model } of read) {
      models.push({
         modelPath,
         modelDef: model.getModelDef?.(),
         sourceInfos: model.getSourceInfos?.() ?? [],
      });
      for (const source of model.getSources?.(true) ?? []) {
         if (source.name && isUnconditionalDenyAuthorize(source)) {
            denyAllSources.add(sourceContextKey(modelPath, source.name));
         }
      }
   }
   const gatedByContext = new Map<string, boolean>();
   const partitionKeyByContext = new Map<string, PartitionKey>();
   const authorizedByContext = new Set<string>();
   // A keyed source's stored values go to any caller who names the key and
   // passes the source's own `#(authorize)`, checked again at search time.
   // What that check cannot see is a lock on a source this one joins, or a
   // secure given, whose scope is not known here. So a source that carries a
   // secure given, or joins one that is denied outright, locked or carries
   // a secure given, keys nothing. Judged per source, as hosted does.
   const lockedByContext = (key: string): boolean => {
      if (pkgIndex.droppedSources?.has(key)) return true;
      const ctx = pkgIndex.sourceContext.get(key);
      return (
         Boolean(ctx?.authorize?.length) ||
         (ctx?.givens ?? []).some(isSecureGiven)
      );
   };
   for (const [key, ctx] of pkgIndex.sourceContext) {
      gatedByContext.set(
         key,
         Boolean(ctx.accessFilter?.length) ||
            Boolean(ctx.authorize?.length) ||
            (ctx.givens ?? []).some(isSecureGiven),
      );
      if (ctx.authorize?.length) authorizedByContext.add(key);
      const joinsLocked = (pkgIndex.topology.get(key) ?? []).some((r) =>
         lockedByContext(sourceContextKey(r.targetModelPath, r.targetSource)),
      );
      const partitionKey = joinsLocked ? undefined : partitionKeyOf(ctx);
      if (partitionKey) partitionKeyByContext.set(key, partitionKey);
   }
   return {
      entities: pkgIndex.directEntities,
      topology: pkgIndex.topology,
      gatedByContext,
      partitionKeyByContext,
      authorizedByContext,
      denyAllSources,
      models,
      ...(packagePath ? { packagePath } : {}),
      ...(dataFiles ? { dataFiles } : {}),
   };
}

/** A gate in a note: it changes the rows a read sees, so it stays in the hash. */
const GATE_NOTE = /#\|?\s*[([{<]?\s*(access_filter|authorize)\b/;

/** A note (`{ text, at }`) that is not a gate: a doc or another tag. */
function isOtherNote(x: unknown): boolean {
   if (!x || typeof x !== "object" || Array.isArray(x)) return false;
   const keys = Object.keys(x);
   const text = (x as { text?: unknown }).text;
   return (
      typeof text === "string" &&
      keys.every((k) => k === "text" || k === "at") &&
      !GATE_NOTE.test(text)
   );
}

/** The keys of the notes a definition carries, its own and those it inherits. */
const NOTE_KEYS = ["notes", "blockNotes", "inherits"];

/**
 * The notes of a source or a field when no gate is among them. The compiler
 * adds the object with the first note, so to hash it empty would read a
 * source's values again for its first `#(doc)`.
 */
function holdsNoGate(x: unknown): boolean {
   if (Array.isArray(x)) return x.every(isOtherNote);
   if (!x || typeof x !== "object") return false;
   return Object.entries(x).every(
      ([key, value]) => NOTE_KEYS.includes(key) && holdsNoGate(value),
   );
}

/**
 * A field the table supplies, not the model: it has no expression and is no
 * joined source. Only its name is hashed, because its type is inferred from
 * the warehouse and can differ between two compiles: a Snowflake VARIANT or
 * OBJECT column's keys and element type come from sampled rows.
 */
function isTableColumn(x: unknown): x is { name: string } {
   if (!x || typeof x !== "object" || Array.isArray(x)) return false;
   const f = x as { name?: unknown; type?: unknown; e?: unknown };
   return (
      typeof f.name === "string" &&
      typeof f.type === "string" &&
      f.e === undefined &&
      !isSourceDef(x as never)
   );
}

function compareFieldNames(a: unknown, b: unknown): number {
   const x = String((a as { name?: unknown })?.name ?? "");
   const y = String((b as { name?: unknown })?.name ?? "");
   return x < y ? -1 : x > y ? 1 : 0;
}

/** The name Malloy gives a query source, with a fresh UUID on every compile. */
const QUERY_SOURCE_NAME = /QuerySource-[0-9a-f-]{36}/g;

/** `value`, its own keys read by `named`; `value` itself where that changes none. */
function withNamedKeys(
   value: unknown,
   named: (text: string) => string,
): unknown {
   if (!value || typeof value !== "object") return value;
   if (Object.keys(value).every((key) => named(key) === key)) return value;
   return Object.fromEntries(
      Object.entries(value).map(([key, v]) => [named(key), v]),
   );
}

/**
 * How a definition's JSON says that it reads the package's own connection:
 * no environment connection can have the name (connection_config.ts).
 */
const OWN_CONNECTION = '"connection":"duckdb"';

/**
 * What a text of a definition holds when the source may read a file that the
 * digest of the version's data files leaves out: a quoted wildcard, which
 * also matches dot names; a dollar quote, whose text is not looked into; a
 * dot name (`.data/x.csv`); the manifest or a model file. A text that only
 * looks like one has the source read again, and nothing worse.
 *
 * The limit: it finds a path written in quotes, not one that SQL puts
 * together (`'publisher.' || 'json'`).
 */
const UNLISTED_READS = [
   /'[^'*?[]*[*?[][^']*'|"[^"*?[]*[*?[][^"]*"/,
   /\$\w*\$/,
   /['"/\\]\.(?!compile-root\b)[^./\\]/,
   /publisher\.json|\.malloy/i,
];

/** The URL a file of the package compiles under: a definition's own, not a read. */
const COMPILED_URL =
   /file:\/+(?:[a-z]:\/)?\.compile-root\/.*?\.(?:malloynb|malloy)/gi;

/**
 * A compiled source in parts: itself, then each source it joins, however deep,
 * by name. A part has the name of what it joins and not its copy, so the walk
 * of a source at the end of a long chain of joins can be paused between two.
 */
function* definitionParts(source: object): Generator<object> {
   const { fields } = source as { fields?: unknown };
   if (!Array.isArray(fields)) {
      yield source;
      return;
   }
   const joined = fields.filter((f) => isSourceDef(f)).sort(compareFieldNames);
   yield {
      ...source,
      fields: fields.map((f) =>
         isSourceDef(f) ? { name: f.name, joinedPart: true } : f,
      ),
   };
   for (const f of joined) yield* definitionParts(f);
}

/** See {@link CatalogSource.readDefinition}. */
export async function readDefinitionOf(
   modelDef: ModelDef | undefined,
   name: string,
   at?: { packagePath: string; modelPath: string; dataFiles?: string },
   yielder: EventLoopYielder = createEventLoopYielder(),
): Promise<string | undefined> {
   const compiled = compiledSource(modelDef, name);
   if (!compiled) return undefined;
   let readsUnlisted = false;
   let readsOwnConnection = false;
   const written = async (named: (text: string) => string) => {
      const digests: string[] = [];
      for (const part of [
         { givens: modelDef?.givens ?? null },
         ...definitionParts(compiled),
      ]) {
         await yielder.maybeYield();
         const text = JSON.stringify(part, (key, value: unknown) => {
            // Left out before anything is named: they are most of a definition.
            if (key === "location" || key === "at") return undefined;
            if (
               (key === "annotations" || NOTE_KEYS.includes(key)) &&
               holdsNoGate(value)
            ) {
               return undefined;
            }
            if (typeof value === "string") {
               const read = value.replace(COMPILED_URL, "");
               const quoted = key === "tablePath" ? `'${read}'` : read;
               readsUnlisted ||= UNLISTED_READS.some((r) => r.test(quoted));
               return named(value).replace(QUERY_SOURCE_NAME, "QuerySource");
            }
            if (!Array.isArray(value)) return withNamedKeys(value, named);
            const kept = value.filter((v) => !isOtherNote(v));
            // Fields by name: their order decides nothing a read returns, and
            // a warehouse can list a table's columns in a different order on
            // the next schema fetch.
            return key === "fields"
               ? kept
                    .map((f) => (isTableColumn(f) ? { name: f.name } : f))
                    .sort((a, b) => compareFieldNames(a, b))
               : kept;
         });
         readsOwnConnection ||= text.includes(OWN_CONNECTION);
         // Its own JSON, kept: its replacer scrubs what moves on every compile.
         digests.push(sha256Hex(text));
      }
      return digests;
   };
   const spelled = (text: string) =>
      at ? spelledAsImported(text, at.modelPath) : text;
   const plain = await written(spelled);
   const readsOwnFiles = at !== undefined && readsOwnConnection;
   const dataFiles = readsUnlisted ? undefined : at?.dataFiles;
   const inFolder = at
      ? packageFolderNamer(at.packagePath, at.modelPath)
      : spelled;
   const parts =
      readsOwnFiles && !dataFiles
         ? await written((text) => inFolder(spelled(text)))
         : plain;
   return digest([
      "read-definition/1",
      parts,
      (readsOwnFiles && dataFiles) || null,
   ]);
}

const SCALAR_GIVEN_TYPES = new Set([
   "number",
   "string",
   "boolean",
   "date",
   "timestamp",
]);

function isSecureGiven(g: SourceContextGiven): boolean {
   return marksSecure(g.annotations ?? []);
}

/**
 * The columns a source's gate splits its rows by, or undefined when the gate
 * does more than split them. The rule is hosted Credible's for a source it
 * keys by the caller's givens (docs/rlac-get-context-design.md section 7.1 in
 * the service repo): every `#(access_filter)` term is `column = $GIVEN` over
 * a declared scalar given, and no given in scope is secure. Under those rules
 * the caller may already send any value of the given to `execute_query`, so
 * returning the values under the key they name shows nothing the query path
 * would refuse. An `#(authorize)` lock does not split rows, since it reads
 * only the caller's givens: a source with one is keyed the same way, and its
 * lock is checked at search time. A source whose only gate is a lock gets an
 * empty key.
 */
export function partitionKeyOf(
   ctx: Pick<SourceContextEntry, "accessFilter" | "authorize" | "givens">,
): PartitionKey | undefined {
   const givens = ctx.givens ?? [];
   if (givens.some(isSecureGiven)) return undefined;
   if (!ctx.accessFilter?.length) return ctx.authorize?.length ? [] : undefined;
   const givenTypes = new Map(
      givens.flatMap((g) => (g.type ? [[g.name, g.type] as const] : [])),
   );
   const byColumn = new Map<string, string>();
   for (const gate of ctx.accessFilter) {
      const terms = accessFilterTerms(gate.expression, givenTypes);
      if (!terms?.length) return undefined;
      for (const term of terms) {
         if (term.op !== "=") return undefined;
         if (!SCALAR_GIVEN_TYPES.has(givenTypes.get(term.given) ?? ""))
            return undefined;
         const seen = byColumn.get(term.field_path);
         if (seen !== undefined && seen !== term.given) return undefined;
         byColumn.set(term.field_path, term.given);
      }
   }
   return [...byColumn]
      .sort(([a], [b]) => comparePaths(a, b))
      .map(([column, given]) => ({
         column,
         given,
         type: givenTypes.get(given) ?? "string",
      }));
}

/** A given named in text: `$NAME`. */
const GIVEN_IN_TEXT = /\$([A-Za-z_][A-Za-z0-9_]*)/g;

/** See {@link CatalogSource.readGivens}. */
async function readGivensOf(
   modelDef: ModelDef | undefined,
   name: string,
   yielder: EventLoopYielder,
): Promise<string[] | undefined> {
   const compiled = compiledSource(modelDef, name);
   if (!compiled) return undefined;
   const declared = modelDef?.givens ?? {};
   const nameOf = (id: string) => declared[id]?.name;
   const names = new Set<string>();
   const ids: string[] = [];
   // A reference node carries the given's id; a gate is note text, `$NAME`.
   const collect = (_key: string, value: unknown) => {
      if (value && typeof value === "object" && !Array.isArray(value)) {
         const v = value as { node?: unknown; id?: unknown; refName?: unknown };
         if (v.node === "given" && typeof v.id === "string") ids.push(v.id);
         if (v.node === "given" && typeof v.refName === "string")
            names.add(v.refName);
      }
      if (typeof value === "string") {
         for (const m of value.matchAll(GIVEN_IN_TEXT)) names.add(m[1]);
      }
      return value;
   };
   for (const part of definitionParts(compiled)) {
      await yielder.maybeYield();
      JSON.stringify(part, collect);
   }
   // A default can name another given.
   for (let i = 0; i < ids.length; i += 1) {
      const given = declared[ids[i]];
      if (!given) continue;
      names.add(given.name);
      for (const u of given.givenUsage ?? []) {
         if (!ids.includes(u.id)) ids.push(u.id);
      }
   }
   for (const n of [...names]) {
      const id = Object.keys(declared).find((k) => nameOf(k) === n);
      for (const u of (id && declared[id]?.givenUsage) || []) {
         const other = nameOf(u.id);
         if (other) names.add(other);
      }
   }
   return [...names].sort();
}

function samePartitionKey(
   a: PartitionKey | undefined,
   b: PartitionKey | undefined,
): boolean {
   return JSON.stringify(a ?? null) === JSON.stringify(b ?? null);
}

function setPartitionKey(source: CatalogSource, key: PartitionKey | undefined) {
   if (key) source.partitionKey = key;
   else delete source.partitionKey;
}
