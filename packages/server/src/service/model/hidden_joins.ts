// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What discovery says of a join to a source the reader may not see: only what
 * the join itself wrote, and the names and types of the fields it reaches,
 * which a query through it needs (docs/discovery-and-access.md).
 *
 * The compiler copies the joined source into the join, its `#(doc)` and gate
 * lines included, so every read that shows a join asks here. Which sources
 * are hidden is the caller's to say, by compiled identity (`name@file`), which
 * an import's rename keeps.
 */

import { isOnRoute } from "../core/annotations/annotation_reader";
import { parseSourceID } from "../core/source_identity";
import { fieldNameOf } from "./ir/fields";

/**
 * What one source says of others, as plain strings: no compiled model is kept.
 */
export interface JoinTree {
   /** Its joins, by alias. */
   readonly byAlias: ReadonlyMap<string, JoinNode>;
   /**
    * Its own fields that say what a joined one does: an output of a view
    * (`by_buyer.name`) or a field of a source that is a query, onto which the
    * compiler copied it, and a field defined as exactly another one, which
    * discovery describes by it. By path, with what was written on the field
    * itself, whatever chain of these leads to the joined field.
    */
   readonly copied: ReadonlyMap<string, readonly Said[]>;
}

interface JoinNode {
   /** What it points at; empty for a table, SQL or a record column. */
   readonly ids: readonly string[];
   /** The annotation lines written on the join, without those it copied. */
   readonly notes: readonly string[];
   /** What it points at, as that says it. */
   readonly target: JoinTree;
}

/** One annotation line of a field, or its expression. */
interface Said {
   readonly text?: string;
   readonly code?: string;
   /** The sources the joins it was read through point at; none: its own. */
   readonly through: readonly string[];
   /** Said of the field this one is defined as, and not copied onto it. */
   readonly lent?: true;
}

type Hidden = (id: string) => boolean;

interface Position {
   line: number;
   character: number;
}

interface Place {
   url?: string;
   range?: { start: Position; end: Position };
}

/** An annotation line as the compiler keeps it. */
interface Note {
   text?: string;
   at?: Place;
}

interface Notes {
   notes?: Note[];
   blockNotes?: Note[];
   inherits?: Notes;
}

/** The part of a compiled source, or of a join to one, that is read here. */
interface Struct {
   type?: string;
   join?: string;
   sourceID?: string;
   referenceID?: string;
   extends?: string;
   query?: Query;
   sources?: unknown[];
   fields?: unknown[];
   pipeline?: Stage[];
   path?: string[];
   code?: string;
   e?: { node?: string; path?: string[] };
   location?: Place;
   annotations?: Notes;
}

interface Query {
   structRef?: unknown;
   pipeline?: Stage[];
}

interface Stage {
   queryFields?: unknown[];
   extendSource?: unknown[];
   outputStruct?: { fields?: unknown[] };
}

/** Stands for the source a line came from when its path leads nowhere. */
const UNRESOLVED = "";

const NO_JOINS: JoinTree = { byAlias: new Map(), copied: new Map() };

/**
 * The sources a compiled join points at. One written in the join itself has no
 * identity of its own, so it is what it is made from: the source it extends,
 * the one its query reads, each member of its `compose(…)`.
 */
export function joinTargetIds(def: unknown): string[] {
   if (!def || typeof def !== "object") return [];
   const struct = def as Struct;
   const id = struct.sourceID ?? struct.referenceID ?? struct.extends;
   if (id !== undefined) return [id];
   const from = struct.query?.structRef;
   return [
      // A bare name is no identity, so no source is known by it: it is hidden.
      ...(typeof from === "string" ? [from] : joinTargetIds(from)),
      ...(struct.sources ?? []).flatMap(joinTargetIds),
   ];
}

/** Every source a join anywhere in `compiled` points at. */
export function joinTargetsWithin(compiled: unknown): Set<string> {
   const ids = new Set<string>();
   const seen = new Set<object>();
   const left = [compiled];
   while (left.length > 0) {
      const value = left.pop();
      if (!value || typeof value !== "object" || seen.has(value)) continue;
      seen.add(value);
      if (typeof (value as Struct).join === "string") {
         for (const id of joinTargetIds(value)) ids.add(id);
      }
      for (const inner of Object.values(value)) left.push(inner);
   }
   return ids;
}

/** A field as the walk of {@link joinTreesOf} sees it. */
interface Read {
   name: string;
   said: Said[];
   /** What it points at, when it is a join. */
   ids: string[];
   join?: Struct;
   /** The fields of a join or a record, or the outputs of a view. */
   inner?: () => Read[];
   /** What a view's earlier stages return: Malloy lists a view by its first. */
   earlier?: () => Read[];
   /** What is said of the field it is defined as. */
   lent?: () => Said[];
}

/**
 * Reads the {@link JoinTree} of a source, or of a query by its outputs, of
 * the compiled model whose `contents` these are.
 */
export function joinTreesOf(
   contents: Readonly<Record<string, unknown>> | undefined,
): (source: unknown) => JoinTree {
   const writtenOn = joinNotesOf(contents);
   // A source joined from many places is one object in the compiled model.
   const reads = new Map<unknown, Read[]>();
   const trees = new Map<unknown, JoinTree>();

   const readsOf = (struct: Struct): Read[] => {
      const known = reads.get(struct.fields);
      if (known) return known;
      const outputs = new Map(
         (struct.query ? outputsOfQuery(struct.query) : []).map((output) => [
            output.name,
            output,
         ]),
      );
      const all = (struct.fields ?? []).flatMap((field): Read[] => {
         const name = fieldNameOf(field);
         if (name === undefined) return [];
         const def = field as Struct & { name?: string };
         if (def.pipeline) {
            const { pipeline } = def;
            const stages = () => stagesOf(pipeline, readsOf(struct));
            return [
               {
                  name,
                  said: saidOn(def),
                  ids: [],
                  inner: () => stages().at(-1) ?? [],
                  earlier: () => stages().slice(0, -1).flat(),
               },
            ];
         }
         // Under the name the query gave it, which a `rename:` keeps.
         const output = outputs.get(def.name ?? name);
         if (output) return [{ ...output, name }];
         const read: Read = { name, said: saidOn(def), ids: [] };
         if (typeof def.join === "string") {
            read.join = def;
            read.ids = joinTargetIds(def);
            read.inner = () => readsOf(def);
         } else if (def.e?.node === "field" && def.e.path) {
            const { path } = def.e;
            read.lent = () => lentAt(all, path);
         }
         return [read];
      });
      reads.set(struct.fields, all);
      return all;
   };

   const outputsOfQuery = ({ structRef, pipeline }: Query): Read[] => {
      const from = (
         typeof structRef === "string" ? contents?.[structRef] : structRef
      ) as Struct | undefined;
      return outputsOf(pipeline ?? [], from ? readsOf(from) : []);
   };

   const outputsOf = (pipeline: readonly Stage[], from: Read[]): Read[] =>
      stagesOf(pipeline, from).at(-1) ?? from;

   const stagesOf = (pipeline: readonly Stage[], from: Read[]): Read[][] => {
      const stages: Read[][] = [];
      let input = from;
      for (const { queryFields, extendSource, outputStruct } of pipeline) {
         const stage = [
            ...input,
            ...(extendSource ? readsOf({ fields: extendSource }) : []),
         ];
         const asked = new Map(
            (queryFields ?? []).map((field) => {
               const def = field as Struct;
               return [def.path?.at(-1) ?? fieldNameOf(field), def];
            }),
         );
         input = (outputStruct?.fields ?? []).flatMap((output): Read[] => {
            const name = fieldNameOf(output);
            if (name === undefined) return [];
            const def = asked.get(name) ?? (output as Struct);
            if (def.pipeline) {
               const { pipeline: nested } = def;
               const inner = () => outputsOf(nested, stage);
               return [{ name, said: saidOn(def), ids: [], inner }];
            }
            if (!def.path) return [{ name, said: saidOn(def), ids: [] }];
            const { inherits: _copied, ...written } = def.annotations ?? {};
            const field = readAt(stage, def.path);
            return [
               {
                  name,
                  said: [
                     ...saidOn({ annotations: written }),
                     ...(field?.said ??
                        saidOn(def).map((said) => ({
                           ...said,
                           through: [UNRESOLVED],
                        }))),
                  ],
                  ids: [],
                  ...(field?.inner && { inner: field.inner }),
               },
            ];
         });
         stages.push(input);
      }
      return stages;
   };

   const treeFrom = (fields: Read[]): JoinTree => {
      const byAlias = new Map<string, JoinNode>();
      const copied = new Map<string, readonly Said[]>();
      const collect = (read: Read, path: string) => {
         if (read.ids.length > 0) return;
         const said = [...read.said, ...(read.lent?.() ?? [])];
         if (said.some(({ through }) => through.length > 0)) {
            copied.set(path, [...(copied.get(path) ?? []), ...said]);
         }
         const within = [
            ...(read.inner?.() ?? []),
            ...(read.earlier?.() ?? []),
         ];
         for (const inner of within) {
            collect(inner, `${path}.${plainName(inner.name)}`);
         }
      };
      for (const read of fields) {
         collect(read, plainName(read.name));
         if (!read.join) continue;
         byAlias.set(plainName(read.name), {
            ids: read.ids,
            notes: writtenOn(read.join).flatMap(({ text }) => text ?? []),
            target: treeOf(read.join),
         });
      }
      return { byAlias, copied };
   };

   const treeOf = (source: unknown): JoinTree => {
      if (!source || typeof source !== "object") return NO_JOINS;
      const struct = source as Struct & Query;
      const key = struct.fields ?? struct.pipeline;
      if (!key) return NO_JOINS;
      const known = trees.get(key);
      if (known) return known;
      const tree = treeFrom(
         struct.fields ? readsOf(struct) : outputsOfQuery(struct),
      );
      trees.set(key, tree);
      return tree;
   };
   return treeOf;
}

function plainName(name: string): string {
   return name.replaceAll("`", "");
}

function saidOn({ annotations, code }: Struct): Said[] {
   return [
      ...allNotes(annotations).flatMap(({ text }) =>
         text ? [{ text, through: [] }] : [],
      ),
      ...(code ? [{ code, through: [] }] : []),
   ];
}

/** The field at `path`, with what each join on the way points at. */
function readAt(fields: Read[], path: readonly string[]): Read | undefined {
   const [name, ...rest] = path;
   const read = fields.find((field) => field.name === name);
   if (!read || rest.length === 0) return read;
   const field = readAt(read.inner?.() ?? [], rest);
   return field && reachedThrough(field, read.ids);
}

/** What is said of the field at `path`, and of the one that is defined as. */
function lentAt(fields: Read[], path: readonly string[]): Said[] {
   const field = readAt(fields, path);
   if (!field) return [{ through: [UNRESOLVED], lent: true }];
   return [...field.said, ...(field.lent?.() ?? [])].map((said) => ({
      ...said,
      lent: true,
   }));
}

function reachedThrough(field: Read, ids: readonly string[]): Read {
   if (ids.length === 0) return field;
   const { inner, lent } = field;
   const through = (said: Said): Said => ({
      ...said,
      through: [...said.through, ...ids],
   });
   return {
      ...field,
      said: field.said.map(through),
      ...(lent && { lent: () => lent().map(through) }),
      ...(inner && {
         inner: () => inner().map((each) => reachedThrough(each, ids)),
      }),
   };
}

function allNotes(annotations: Notes | undefined): Note[] {
   if (!annotations) return [];
   return [
      ...allNotes(annotations.inherits),
      ...(annotations.blockNotes ?? []),
      ...(annotations.notes ?? []),
   ];
}

/**
 * The annotation lines the author wrote on a join. A join with none holds the
 * joined source's, with nothing that says so but where each was written.
 * - In the join's own file, when what it points at is in others: no import
 *   leads from there back to this file, so the line cannot be theirs.
 * - Else inside the statement of a source, and not one of the lines above
 *   that source itself.
 * A line that neither shows to be the join's own is left out.
 */
export function joinNotesOf(
   contents: Readonly<Record<string, unknown>> | undefined,
): (join: unknown) => Note[] {
   const sources = Object.values(contents ?? {}).filter(
      (entry): entry is Struct =>
         !!entry && typeof entry === "object" && "fields" in entry,
   );
   return (join) => notesWrittenOn(join as Struct, sources);
}

function notesWrittenOn(join: Struct, sources: readonly Struct[]): Note[] {
   const ids = joinTargetIds(join);
   const file = join.location?.url;
   const elsewhere =
      file !== undefined &&
      ids.length > 0 &&
      ids.every((id) => {
         const url = parseSourceID(id)?.url;
         return url !== undefined && url !== file;
      });
   return allNotes(join.annotations).filter(({ text, at }) => {
      if (!text || !at?.url || !at.range) return false;
      return (
         (elsewhere && at.url === file) ||
         sources.some(
            (source) =>
               holds(source.location, at) &&
               !allNotes(source.annotations).some((n) => samePlace(n.at, at)),
         )
      );
   });
}

function atOrBefore(a: Position, b: Position): boolean {
   return a.line < b.line || (a.line === b.line && a.character <= b.character);
}

function holds(outer: Place | undefined, inner: Place): boolean {
   return (
      !!outer?.range &&
      !!inner.range &&
      outer.url === inner.url &&
      atOrBefore(outer.range.start, inner.range.start) &&
      atOrBefore(inner.range.end, outer.range.end)
   );
}

function samePlace(a: Place | undefined, b: Place): boolean {
   return !!a && holds(a, b) && holds(b, a);
}

/**
 * The first join on `path` (`buyer`, or `buyer.origin.code` for a field) that
 * points at a hidden source, and whether the path ends there. Undefined when
 * the path crosses none.
 */
export function hiddenJoinOn(
   tree: JoinTree | undefined,
   path: string,
   hidden: Hidden,
): { join: JoinNode; last: boolean } | undefined {
   for (const { join, rest } of joinsOn(tree, path)) {
      if (join.ids.some(hidden)) return { join, last: rest === undefined };
      const inner = rest && hiddenJoinOn(join.target, rest, hidden);
      if (inner) return inner;
   }
   return undefined;
}

/** The joins `path` can begin with, each with the rest of the path after it. */
function joinsOn(
   tree: JoinTree | undefined,
   path: string,
): { join: JoinNode; rest: string | undefined }[] {
   const plain = plainName(path);
   // By prefix, not split at dots: a quoted alias can hold one.
   return [...(tree ?? NO_JOINS).byAlias].flatMap<
      ReturnType<typeof joinsOn>[number]
   >(([alias, join]) =>
      plain === alias
         ? [{ join, rest: undefined }]
         : plain.startsWith(`${alias}.`)
           ? [{ join, rest: plain.slice(alias.length + 1) }]
           : [],
   );
}

/** What a field that says what a hidden source does may still say. */
interface Cut {
   /** The annotation lines that are its own, or of a source that is shown. */
   lines: string[];
   /** Those of the fields it is defined as, which describe it when it has none. */
   lent: string[];
   /**
    * Of the lines listed on it, those that are not a hidden source's and may
    * not quote one. A listing does not say where a line was written, so one
    * that both wrote alike stays as often as the field itself has it.
    */
   keep(listed: readonly string[]): boolean[];
}

/**
 * For the field at `path`, when the compiler copied onto it what a hidden
 * source wrote: what is left without that. Undefined when nothing was.
 */
export function copiedFromHidden(
   tree: JoinTree | undefined,
   path: string,
   hidden: Hidden,
): Cut | undefined {
   const said = tree?.copied.get(plainName(path));
   if (!said) {
      for (const { join, rest } of joinsOn(tree, path)) {
         const cut = rest && copiedFromHidden(join.target, rest, hidden);
         if (cut) return cut;
      }
      return undefined;
   }
   const isHidden = ({ through }: Said) =>
      through.some((id) => id === UNRESOLVED || hidden(id));
   if (!said.some(isHidden)) return undefined;
   const left = said.filter((s) => s.text !== undefined && !isHidden(s));
   const textsOf = (lent: boolean) =>
      left.flatMap((s) => (!!s.lent === lent && s.text ? [s.text] : []));
   const lines = textsOf(false);
   const lost = said.filter(isHidden);
   const texts = new Set(lost.flatMap(({ text }) => text?.trim() ?? []));
   return {
      lines,
      lent: textsOf(true),
      keep: (listed) => {
         const own = lines.map((line) => line.trim());
         return listed.map((line) => {
            // Malloy's own line on an output quotes the expression of its field.
            if (!texts.has(line.trim())) return !isOnRoute(line, "malloy");
            const at = own.indexOf(line.trim());
            if (at >= 0) own.splice(at, 1);
            return at >= 0;
         });
      },
   };
}

/** Whether a join of `tree`, however deep, points at a source `is` holds for. */
export function joinsReach(tree: JoinTree | undefined, is: Hidden): boolean {
   const seen = new Set<JoinTree>();
   const reaches = (at: JoinTree): boolean => {
      if (seen.has(at)) return false;
      seen.add(at);
      return (
         [...at.byAlias.values()].some(
            (join) => join.ids.some(is) || reaches(join.target),
         ) ||
         [...at.copied.values()].some((said) =>
            said.some(({ through }) => through.some(is)),
         )
      );
   };
   return tree !== undefined && reaches(tree);
}

/** How a listing of a source's fields nests them and writes one down. */
export interface FieldShape<F> {
   fieldsOf(field: F): F[] | undefined;
   withFields(field: F, fields: F[]): F;
   /** The field's name and type alone, with `notes` as its annotations. */
   outline(field: F, notes: readonly string[]): F;
   /** The field, and those its type nests, without the lines `cutAt` withholds. */
   withoutLines(
      field: F,
      cutAt: (path: string) => Cut | undefined,
      path: string,
   ): F;
}

/**
 * `fields` without what hidden sources say: each join to one cut to its
 * outline, and what the compiler copied from one onto another field left out.
 */
export function withoutHiddenTargets<F extends { kind: string; name: string }>(
   fields: F[],
   tree: JoinTree,
   hidden: Hidden,
   shape: FieldShape<F>,
): F[] {
   if (!joinsReach(tree, hidden)) return fields;
   const cutAt = (path: string) => copiedFromHidden(tree, path, hidden);
   const own = (field: F, path: string): F => {
      const shown = shape.withoutLines(field, cutAt, path);
      const inner = shape.fieldsOf(shown);
      return inner
         ? shape.withFields(
              shown,
              inner.map((each) => own(each, `${path}.${each.name}`)),
           )
         : shown;
   };
   return fields.map((field) => {
      const join =
         field.kind === "join"
            ? tree.byAlias.get(plainName(field.name))
            : undefined;
      if (!join) return own(field, field.name);
      if (join.ids.some(hidden)) return shape.outline(field, join.notes);
      const inner = shape.fieldsOf(field);
      return inner
         ? shape.withFields(
              field,
              withoutHiddenTargets(inner, join.target, hidden, shape),
           )
         : field;
   });
}

/** A field of a Malloy `SourceInfo` or `QueryInfo`, as far as it is read here. */
interface InfoField {
   kind: string;
   name: string;
   type?: unknown;
   relationship?: string;
   annotations?: { value: string }[];
   schema?: { fields: InfoField[] };
}

const INFO_FIELDS: FieldShape<InfoField> = {
   fieldsOf: (field) => field.schema?.fields,
   withFields: (field, fields) => ({ ...field, schema: { fields } }),
   outline: ({ kind, name, type, relationship, schema }, notes) => ({
      kind,
      name,
      ...(type !== undefined && { type: withoutAnnotations(type) }),
      ...(relationship && { relationship }),
      ...(notes.length > 0 && {
         annotations: notes.map((value) => ({ value })),
      }),
      ...(schema && {
         schema: {
            fields: schema.fields.map((f) => INFO_FIELDS.outline(f, [])),
         },
      }),
   }),
   withoutLines: (field, cutAt, path) => {
      const { annotations } = field;
      const kept =
         annotations &&
         cutAt(path)?.keep(annotations.map(({ value }) => value));
      return {
         ...field,
         ...(kept && { annotations: annotations.filter((_, i) => kept[i]) }),
         ...(field.type !== undefined && {
            type: typeWithoutLines(field.type, cutAt, path),
         }),
      };
   },
};

/** A nested result's type, its members cut like any other field. */
function typeWithoutLines(
   type: unknown,
   cutAt: (path: string) => Cut | undefined,
   path: string,
): unknown {
   if (!type || typeof type !== "object") return type;
   const { element_type, fields, ...rest } = type as {
      element_type?: unknown;
      fields?: InfoField[];
   };
   return {
      ...rest,
      ...(element_type !== undefined && {
         element_type: typeWithoutLines(element_type, cutAt, path),
      }),
      ...(fields && {
         fields: fields.map((field) =>
            INFO_FIELDS.withoutLines(field, cutAt, `${path}.${field.name}`),
         ),
      }),
   };
}

/** A field's type without the descriptions of a record's members. */
function withoutAnnotations(type: unknown): unknown {
   if (Array.isArray(type)) return type.map(withoutAnnotations);
   if (!type || typeof type !== "object") return type;
   return Object.fromEntries(
      Object.entries(type).flatMap(([key, value]) =>
         key === "annotations" ? [] : [[key, withoutAnnotations(value)]],
      ),
   );
}

/** A Malloy `SourceInfo` or `QueryInfo` without what hidden sources say. */
export function infoWithoutHiddenTargets<T extends { schema: unknown }>(
   info: T,
   tree: JoinTree,
   hidden: Hidden,
): T {
   const schema = info.schema as { fields: InfoField[] };
   const fields = withoutHiddenTargets(
      schema.fields,
      tree,
      hidden,
      INFO_FIELDS,
   );
   return fields === schema.fields
      ? info
      : { ...info, schema: { ...schema, fields } };
}
