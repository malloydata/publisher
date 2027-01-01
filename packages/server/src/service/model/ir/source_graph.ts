// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The source graph governance walks: the derivation hops from one struct to
 * the structs it was built from. Three hops, read off compiler-set IR only:
 *
 *  - the declaration a struct derives from, via `ModelDef.sourceRegistry`
 *    ({@link resolveDeclaredSource});
 *  - a `query_source`'s base, via `query.structRef`
 *    ({@link resolveQuerySourceBase});
 *  - a `query_source`'s resolved composite member, via
 *    `query.compositeResolvedSourceDef` ({@link resolveCompositeResolvedBase}).
 *
 * And the one base edge a source is built from ({@link sourceBaseEdge}),
 * which the source map walks: a rename, an `extend`, a query's base, and the
 * base of an extension of a table-backed source, for which Malloy records no
 * edge ({@link inferredExtendedSource}).
 *
 * Bundled into the package-load worker: keep imports to `@malloydata/malloy` types.
 */

import { isSourceDef, type ModelDef, type SourceDef } from "@malloydata/malloy";
import {
   joiningKeySide,
   recordedKeyType,
   type KeySide,
   type KeyType,
} from "./key_type";
import { routeOfNote } from "../../core/annotations/annotation_reader";
import { fileKey } from "../../core/overlay_key";
import { declaredNotes } from "./declared_notes";

/**
 * The declared source a struct was created from, via `ModelDef.sourceRegistry`
 * (`referenceID` first, then `sourceID`).
 *
 * Collapsing the last two outcomes would fail open:
 *  - `resolved`: the declaration this struct derives from.
 *  - `none`: nothing to follow (no id, no registry, or the entry is `struct`
 *    itself). The common case for a top-level source; means "no gate here".
 *  - `unresolvable`: an entry exists but does not yield a usable `SourceDef`.
 *    The base exists and cannot be read, so the caller denies.
 */
export function resolveDeclaredSource(
   struct: SourceDef,
   modelDef: ModelDef | undefined,
):
   | { kind: "resolved"; source: SourceDef }
   | { kind: "none" }
   | { kind: "unresolvable" } {
   if (!modelDef) return { kind: "none" };
   let sawBrokenEntry = false;
   for (const id of [struct.referenceID, struct.sourceID]) {
      const entry = id ? modelDef.sourceRegistry?.[id]?.entry : undefined;
      if (!entry) continue;
      const declared =
         entry.type === "source_registry_reference"
            ? modelDef.contents[entry.name]
            : entry;
      // Its own declaration — nothing to inherit from, and not a failure.
      if (declared === struct) continue;
      if (!declared || !isSourceDef(declared)) {
         sawBrokenEntry = true;
         continue;
      }
      return { kind: "resolved", source: declared };
   }
   return sawBrokenEntry ? { kind: "unresolvable" } : { kind: "none" };
}

/**
 * The `SourceDef` a `query_source` (`Z is X -> {...}`) derives from, via
 * `query.structRef`; `undefined` if `struct` is not a `query_source` or the
 * ref does not resolve to a `SourceDef`.
 *
 * Duck-typed because `QuerySourceDef` is not exported from the package root.
 */
export function resolveQuerySourceBase(
   struct: SourceDef,
   modelDef: ModelDef | undefined,
): SourceDef | undefined {
   const duck = struct as unknown as {
      type: string;
      query?: { structRef?: SourceDef | string };
   };
   if (duck.type !== "query_source") return undefined;
   const ref = duck.query?.structRef;
   const base = typeof ref === "string" ? modelDef?.contents[ref] : ref;
   return base && isSourceDef(base) ? base : undefined;
}

/**
 * For a `query_source` whose base is a composite (`qs is compose(a, b) ->
 * {...}`), the member Malloy resolved for this derivation. It is carried on
 * `query.compositeResolvedSourceDef`, not `query.structRef` (the raw
 * composite).
 */
export function resolveCompositeResolvedBase(
   struct: SourceDef,
): SourceDef | undefined {
   const duck = struct as unknown as {
      type: string;
      query?: { compositeResolvedSourceDef?: SourceDef };
   };
   return duck.type === "query_source"
      ? duck.query?.compositeResolvedSourceDef
      : undefined;
}

/**
 * Every struct reachable from `roots` (excluded) by the two hops
 * {@link effectiveAncestorGateExprs} takes, transitively.
 *
 * `modelDef.contents` plus `sourceRegistry` does not cover everything the
 * gate walks reach: an imported `query_source`'s base arrives inline on
 * `query.structRef`, and a composite's resolved member lives in neither. A
 * sweep asking "is there a gate anywhere the walks look" must follow both or
 * it answers `false` for a gated model. Identity-guarded against cycles.
 */
export function derivedStructsReachable(
   roots: readonly SourceDef[],
   modelDef: ModelDef | undefined,
): SourceDef[] {
   const seen = new Set<SourceDef>(roots);
   const found: SourceDef[] = [];
   const worklist: SourceDef[] = [...roots];
   for (let i = 0; i < worklist.length; i++) {
      const struct = worklist[i];
      for (const next of [
         resolveQuerySourceBase(struct, modelDef),
         resolveCompositeResolvedBase(struct),
      ]) {
         if (!next || seen.has(next)) continue;
         seen.add(next);
         found.push(next);
         worklist.push(next);
      }
   }
   return found;
}

/**
 * The source `struct` extends (`source: b is a extend { … }` records
 * `extends: "a@url"`), resolved through the source registry; undefined for a
 * source that extends nothing or whose base the registry does not hold.
 */
export function resolveExtendedSource(
   struct: SourceDef,
   modelDef: ModelDef | undefined,
): SourceDef | undefined {
   const id = (struct as unknown as { extends?: unknown }).extends;
   if (typeof id !== "string" || !modelDef) return undefined;
   const entry = modelDef.sourceRegistry?.[id]?.entry;
   if (!entry) return undefined;
   const declared =
      entry.type === "source_registry_reference"
         ? modelDef.contents[entry.name]
         : entry;
   return declared && isSourceDef(declared) && declared !== struct
      ? declared
      : undefined;
}

// ---------------------------------------------------------------------------
// The base edge: the one source a declaration is built from
// ---------------------------------------------------------------------------

/** The compiled source shape the base edge reads: compiler-set IR fields only. */
interface BaseEdgeDef {
   type?: unknown;
   sourceID?: unknown;
   referenceID?: unknown;
   extends?: unknown;
   connection?: unknown;
   tablePath?: unknown;
   location?: {
      url?: unknown;
      range?: { start?: { line?: unknown; character?: unknown } };
   };
   annotations?: unknown;
   fields?: unknown;
   filterList?: unknown;
   query?: { structRef?: unknown };
}

/** The model shape the base edge resolves ids in. */
interface BaseEdgeModel {
   contents?: Record<string, unknown>;
   sourceRegistry?: Record<
      string,
      { entry?: { type?: string; name?: string } & BaseEdgeDef }
   >;
   imports?: { importURL?: unknown; location?: { url?: unknown } }[];
}

/**
 * How a source reaches its base: `rename` (`r is s`, by `referenceID`),
 * `extends` (`e is s extend { … }`), or `query` (`q is s -> { … }`).
 */
type SourceBaseHop = "rename" | "extends" | "query";

/** A source's base edge (see {@link sourceBaseEdge}). */
export interface SourceBaseEdge {
   hop: SourceBaseHop;
   /** The base's sourceID, when the hop names one. */
   sourceID: string | undefined;
   /** The base's definition, when it resolves in this model. */
   def: unknown;
}

/**
 * A model's definition for a sourceID, through its source registry, or, when
 * the registry holds no entry for it (a model read as its `contents` alone,
 * as the materialize planner reads it), the source in `contents` declared
 * with that sourceID. Without the second, a rename's referent did
 * not resolve there, so a rename alike its referent left every later
 * extension of either with no base edge.
 */
function registryDef(
   model: BaseEdgeModel | undefined,
   id: string,
): BaseEdgeDef | undefined {
   const entry = model?.sourceRegistry?.[id]?.entry;
   if (!entry) return declaredInContents(model, id);
   if (entry.type === "source_registry_reference" && entry.name) {
      return model?.contents?.[entry.name] as BaseEdgeDef | undefined;
   }
   return entry;
}

/** The source in a model's `contents` declared with sourceID `id`. */
function declaredInContents(
   model: BaseEdgeModel | undefined,
   id: string,
): BaseEdgeDef | undefined {
   return Object.values(model?.contents ?? {}).find(
      (value): value is BaseEdgeDef =>
         !!value &&
         typeof value === "object" &&
         (value as BaseEdgeDef).sourceID === id,
   );
}

/** The sourceID a `structRef` names: itself, or an embedded definition's. */
function structRefId(structRef: unknown): string | undefined {
   if (typeof structRef === "string") return structRef;
   const id = (structRef as { sourceID?: unknown } | null)?.sourceID;
   return typeof id === "string" && id.length > 0 ? id : undefined;
}

/** A query-shaped source's base: a name in the model, a sourceID, or embedded. */
function queryBaseDef(
   def: BaseEdgeDef,
   model: BaseEdgeModel | undefined,
): BaseEdgeDef | undefined {
   if (def.type !== "query_source") return undefined;
   const ref = def.query?.structRef;
   if (typeof ref !== "string") {
      return ref && typeof ref === "object" ? (ref as BaseEdgeDef) : undefined;
   }
   const byName = model?.contents?.[ref] as BaseEdgeDef | undefined;
   if (byName && typeof byName === "object") return byName;
   return registryDef(model, ref);
}

/**
 * The one source `def` is built from, and the hop that reaches it, or
 * undefined for a table, SQL source or composite. Read off compiler-set IR:
 *
 *  - a rename (`r is s`) records `referenceID: s`, read first: Malloy copies
 *    its referent's own `extends` onto a rename, so a rename's `extends`
 *    names its referent's base, the grandparent;
 *  - an extension of a query or SQL source records `extends`;
 *  - an extension of a table-backed source records neither, and its base is
 *    read from what the compiler shares and copies
 *    ({@link inferredExtendedSource});
 *  - a query-shaped source's base is `query.structRef`.
 */
export function sourceBaseEdge(
   def: unknown,
   modelDef: unknown,
): SourceBaseEdge | undefined {
   const d = def as BaseEdgeDef | undefined;
   const model = modelDef as BaseEdgeModel | undefined;
   const own = typeof d?.sourceID === "string" ? d.sourceID : undefined;
   if (typeof d?.referenceID === "string" && d.referenceID !== own) {
      return {
         hop: "rename",
         sourceID: d.referenceID,
         def: registryDef(model, d.referenceID),
      };
   }
   if (typeof d?.extends === "string") {
      return {
         hop: "extends",
         sourceID: d.extends,
         def: registryDef(model, d.extends),
      };
   }
   if (d?.type === "query_source") {
      return {
         hop: "query",
         sourceID: structRefId(d.query?.structRef),
         def: queryBaseDef(d, model),
      };
   }
   const inferred = inferredExtendedSource(def, modelDef) as
      | BaseEdgeDef
      | undefined;
   return inferred
      ? {
           hop: "extends",
           sourceID: inferred.sourceID as string,
           def: inferred,
        }
      : undefined;
}

/**
 * The next definition up a chain: each hop of {@link sourceBaseEdge} tried in
 * turn when the one before does not resolve in this model, so a rename whose
 * referent the registry lacks still reaches the base its copied `extends`
 * names.
 */
export function nextSourceInChain(def: unknown, modelDef: unknown): unknown {
   const d = def as BaseEdgeDef | undefined;
   const model = modelDef as BaseEdgeModel | undefined;
   if (!d || typeof d !== "object") return undefined;
   const own = typeof d.sourceID === "string" ? d.sourceID : undefined;
   return (
      (typeof d.referenceID === "string" && d.referenceID !== own
         ? registryDef(model, d.referenceID)
         : undefined) ??
      (typeof d.extends === "string"
         ? registryDef(model, d.extends)
         : undefined) ??
      queryBaseDef(d, model) ??
      inferredExtendedSource(def, modelDef)
   );
}

/** Per compiled model, each table-backed source's inferred base, and its files (memo). */
const inferredMemo = new WeakMap<
   object,
   { bases: Map<unknown, BaseEdgeDef | null>; files: ModelFiles }
>();

/** Per field object, the signature it is compared by. */
const fieldSignatures = new WeakMap<object, string>();

/**
 * A field's identity across an extension, which copies it: its whole compiled
 * definition, with a joined source's own fields summarised by name (a join
 * field embeds the joined source).
 */
function fieldSignature(field: unknown): string {
   if (!field || typeof field !== "object") return String(field);
   const cached = fieldSignatures.get(field);
   if (cached !== undefined) return cached;
   const signature = JSON.stringify(
      field,
      function (this: unknown, key: string, value: unknown) {
         if (key === "fields" && this !== field && Array.isArray(value)) {
            return value.map((f) => fieldKeyOf(f) ?? null);
         }
         return value;
      },
   );
   fieldSignatures.set(field, signature);
   return signature;
}

function fieldKeyOf(field: unknown): string | undefined {
   const f = field as { as?: unknown; name?: unknown } | undefined;
   return typeof f?.as === "string"
      ? f.as
      : typeof f?.name === "string"
        ? f.name
        : undefined;
}

/** Per definition, its fields' signatures by name. */
const definitionSignatures = new WeakMap<object, Map<string, string>>();

/** Each field's signature, by name. */
function signaturesByName(def: BaseEdgeDef): Map<string, string> {
   const cached = definitionSignatures.get(def);
   if (cached) return cached;
   const out = new Map<string, string>();
   for (const f of Array.isArray(def.fields) ? def.fields : []) {
      const key = fieldKeyOf(f);
      if (key !== undefined) out.set(key, fieldSignature(f));
   }
   definitionSignatures.set(def, out);
   return out;
}

/** Whether `base`'s filters open `ext`'s, in order (an extension appends). */
function filtersPrefix(base: BaseEdgeDef, ext: BaseEdgeDef): boolean {
   const b = Array.isArray(base.filterList) ? base.filterList : [];
   const e = Array.isArray(ext.filterList) ? ext.filterList : [];
   if (b.length > e.length) return false;
   return b.every(
      (f, i) => f === e[i] || JSON.stringify(f) === JSON.stringify(e[i]),
   );
}

/**
 * What a source adds over a base it extends or renames, read from the
 * compiled definitions: whether its filters are more than its base's, the
 * names whose field it holds differently (a `rename:` onto a base name, or a
 * re-annotated `include:` item), and the fields only it has, in its order.
 * Read across any number of `extend` hops, since each copies its base's
 * fields and appends its own filters.
 */
export interface SourceDelta {
   addsFilter: boolean;
   changed: string[];
   added: unknown[];
}

export function sourceDelta(ext: unknown, base: unknown): SourceDelta {
   const e = (ext ?? {}) as BaseEdgeDef;
   const b = (base ?? {}) as BaseEdgeDef;
   const theirs = signaturesByName(b);
   const changed: string[] = [];
   const added: unknown[] = [];
   for (const f of Array.isArray(e.fields) ? e.fields : []) {
      const name = fieldKeyOf(f);
      if (name === undefined) continue;
      const signature = theirs.get(name);
      if (signature === undefined) added.push(f);
      else if (signature !== fieldSignature(f)) changed.push(name);
   }
   const own = Array.isArray(e.filterList) ? e.filterList.length : 0;
   const inherited = Array.isArray(b.filterList) ? b.filterList.length : 0;
   return {
      addsFilter: own !== inherited || !filtersPrefix(b, e),
      changed,
      added,
   };
}

/** What of a source says which one it is or where it was written, not what it holds. */
const NAMING_KEYS: ReadonlySet<string> = new Set([
   "as",
   "sourceID",
   "referenceID",
   "extends",
   "location",
   "annotations",
   "fields",
   "filterList",
]);

/** The routes of notes that change nothing a query answers: documentation and chart tags. */
const ONLY_SAID: ReadonlySet<string | undefined> = new Set(["", '"', "doc"]);

/**
 * The `sourceID` of the source that `def` is only another name for (`b is a`,
 * `b is a extend {}`, over any number of such hops), or undefined. Its own
 * documentation is no difference. An access rule or any other `#(…)` or `#@` note
 * of its own is one, as are arguments and parameters, which a query can give.
 */
export function sourceRenamed(
   def: unknown,
   modelDef: { contents?: Readonly<Record<string, unknown>> },
): string | undefined {
   let named: string | undefined;
   let at = def as Record<string, unknown>;
   for (let hops = 0; hops < 64; hops++) {
      const edge = sourceBaseEdge(at, modelDef);
      const base = edge?.def as Record<string, unknown> | undefined;
      if (!edge?.sourceID || edge.hop === "query" || !base) break;
      if (!addsNothing(at, base, modelDef)) break;
      named = edge.sourceID;
      at = base;
   }
   return named;
}

/** Whether `def`, built on `base`, holds what it holds and no more, as {@link sourceRenamed} reads it. */
export function addsNothing(
   def: Record<string, unknown>,
   base: Record<string, unknown>,
   { contents = {} }: { contents?: Readonly<Record<string, unknown>> },
): boolean {
   const none = (value: unknown) => Object.keys(value ?? {}).length === 0;
   if (!none(def.arguments) || !none(def.parameters)) return false;
   const { addsFilter, changed, added } = sourceDelta(def, base);
   const count = ({ fields }: Record<string, unknown>) =>
      Array.isArray(fields) ? fields.length : 0;
   if (
      addsFilter ||
      changed.length > 0 ||
      added.length > 0 ||
      count(def) !== count(base)
   ) {
      return false;
   }
   const same = [...new Set([...Object.keys(def), ...Object.keys(base)])].every(
      (key) =>
         NAMING_KEYS.has(key) ||
         def[key] === base[key] ||
         (none(def[key]) && none(base[key])) ||
         JSON.stringify(def[key]) === JSON.stringify(base[key]),
   );
   return (
      same &&
      declaredNotes(def, contents).every(({ text }) =>
         ONLY_SAID.has(routeOfNote(text)),
      )
   );
}

/**
 * The names of the source's own fields a field's value reads directly, from
 * the compiler's record of its references (a function call records the row
 * itself, an empty path, which names no field), or undefined when it
 * recorded none or the field reads a path (a join, a record).
 */
export function fieldNameReads(field: unknown): string[] | undefined {
   const usage = (field as IrField | undefined)?.refSummary?.fieldUsage;
   if (!Array.isArray(usage)) return undefined;
   const out: string[] = [];
   for (const u of usage) {
      const path = u?.path;
      if (!Array.isArray(path)) return undefined;
      // The source's own rows, as an expression's call records them.
      if (path.length === 0) continue;
      if (path.length !== 1 || typeof path[0] !== "string") return undefined;
      if (!out.includes(path[0])) out.push(path[0]);
   }
   return out;
}

/** Per field object, its signature without the parts a `rename:` sets. */
const renamedSignatures = new WeakMap<object, string>();

/**
 * A field's signature as a `rename:` leaves it: a rename copies the field
 * under a new name (`as`), at the rename's own location, with its references
 * recorded there, and changes nothing else.
 */
function renameSignature(field: unknown): string {
   if (!field || typeof field !== "object") return String(field);
   const cached = renamedSignatures.get(field);
   if (cached !== undefined) return cached;
   const {
      as: _as,
      location: _location,
      refSummary: _refSummary,
      ...rest
   } = field as Record<string, unknown>;
   const signature = fieldSignature(rest);
   renamedSignatures.set(field, signature);
   return signature;
}

/**
 * `a` is at most `b`: its filters open `b`'s, and each of its fields is in `b`
 * unchanged, or renamed (`rename: n is f` keeps `f` as `name` and sets `as`).
 */
function atMost(a: BaseEdgeDef, b: BaseEdgeDef): boolean {
   if (!filtersPrefix(a, b)) return false;
   const theirs = signaturesByName(b);
   const renamed = new Map<string, unknown>();
   for (const f of Array.isArray(b.fields) ? b.fields : []) {
      const g = f as { name?: unknown; as?: unknown };
      if (typeof g.as === "string" && typeof g.name === "string") {
         renamed.set(g.name, f);
      }
   }
   for (const f of Array.isArray(a.fields) ? a.fields : []) {
      const name = fieldKeyOf(f);
      if (name === undefined) continue;
      if (theirs.get(name) === fieldSignature(f)) continue;
      const own = (f as { as?: unknown }).as;
      const copy = own === undefined ? renamed.get(name) : undefined;
      if (copy === undefined || renameSignature(copy) !== renameSignature(f)) {
         return false;
      }
   }
   return true;
}

/** Where a source's own statement starts, when the compiler recorded it. */
function startOf(
   def: BaseEdgeDef,
): { url: string; line: number; character: number } | undefined {
   const url = def.location?.url;
   const start = def.location?.range?.start;
   return typeof url === "string" &&
      typeof start?.line === "number" &&
      typeof start.character === "number"
      ? { url, line: start.line, character: start.character }
      : undefined;
}

/**
 * Where `other` is declared relative to `ext`: earlier in the same file or in
 * a file `ext`'s file imports (`before`), later or in a file importing it
 * (`after`), or `unknown`. `ModelDef.imports` lists the compiled model's own
 * imports, not its imports' imports, so an order it does not show is unknown,
 * never assumed.
 */
function orderOf(
   other: BaseEdgeDef,
   ext: BaseEdgeDef,
   files: ModelFiles,
): "before" | "after" | "unknown" {
   const o = startOf(other);
   const e = startOf(ext);
   if (!o || !e) return "unknown";
   if (o.url === e.url || files.keyOf(o.url) === files.keyOf(e.url)) {
      return o.line < e.line || (o.line === e.line && o.character < e.character)
         ? "before"
         : "after";
   }
   if (files.imports(e.url, o.url)) return "before";
   if (files.imports(o.url, e.url)) return "after";
   return "unknown";
}

/**
 * Which file of a model imports which, however its URLs are spelled. Each URL's key is
 * worked out once: a model can compare every pair of its sources.
 */
class ModelFiles {
   private readonly keys = new Map<string, string>();
   /** By importing file, the files it imports. */
   private imported?: Map<string, Set<string>>;

   constructor(private readonly model: BaseEdgeModel | undefined) {}

   keyOf(url: string): string {
      let key = this.keys.get(url);
      if (key === undefined) this.keys.set(url, (key = fileKey(url)));
      return key;
   }

   imports(from: string, to: string): boolean {
      if (!this.imported) {
         this.imported = new Map();
         for (const { location, importURL } of this.model?.imports ?? []) {
            if (typeof location?.url !== "string") continue;
            if (typeof importURL !== "string") continue;
            const key = this.keyOf(location.url);
            const files = this.imported.get(key) ?? new Set();
            this.imported.set(key, files.add(this.keyOf(importURL)));
         }
      }
      return this.imported.get(this.keyOf(from))?.has(this.keyOf(to)) === true;
   }
}

/**
 * Whether `def` may be built on `base` with nothing to show it. Malloy
 * records the base of every definition over a query or `.sql()`, and over a
 * table a rename's alone: an extension's is inferred, and one that drops or
 * hides a field, or is written in a query, has none, or another's.
 */
export function mayExtendTable(def: unknown, base: unknown): boolean {
   const [d, b] = [def, base] as (BaseEdgeDef | undefined)[];
   return (
      d?.type === "table" &&
      b?.type === "table" &&
      d.connection === b.connection &&
      d.tablePath === b.tablePath
   );
}

/** Per compiled model, its source definitions. */
const sourcesMemo = new WeakMap<object, BaseEdgeDef[]>();

/** Every source definition a model holds, once each. */
export function modelSources(modelDef: unknown): BaseEdgeDef[] {
   const model = modelDef as BaseEdgeModel | undefined;
   const cached = model ? sourcesMemo.get(model) : undefined;
   if (cached) return cached;
   const found = collectSources(model);
   if (model) sourcesMemo.set(model, found);
   return found;
}

function collectSources(model: BaseEdgeModel | undefined): BaseEdgeDef[] {
   const out = new Set<BaseEdgeDef>();
   for (const value of Object.values(model?.contents ?? {})) {
      const d = value as BaseEdgeDef;
      if (d && typeof d === "object" && typeof d.sourceID === "string") {
         out.add(d);
      }
   }
   for (const id of Object.keys(model?.sourceRegistry ?? {})) {
      const d = registryDef(model, id);
      if (d && typeof d.sourceID === "string") out.add(d);
   }
   return [...out];
}

/**
 * The base of an extension of a table-backed source, for which Malloy records
 * no `extends` and no `referenceID` (it sets `extends` only on a query or SQL
 * source), read from what the compiler shares and copies, never from text. A
 * candidate base:
 *
 *  - holds the annotations object the extension holds (an extension that
 *    declares no annotation shares its base's), or the one the extension's
 *    own `inherits` (one that declares an annotation gets a fresh object over
 *    its base's; see declared_notes.ts);
 *  - reads the same table on the same connection;
 *  - has every field of its own in the extension, unchanged (an extension
 *    copies its base's fields, access modifiers included, and adds its own);
 *  - has filters that open the extension's (an extension appends its own);
 *  - is declared earlier in the file, or in a file this one imports.
 *
 * The base is the candidate every other is at most. When several are alike
 * (a source and its rename, or an empty `extend {}` of it), it is the one the
 * others are built from, which they add nothing to. Two candidates neither of
 * which holds the other give no edge: an unresolved base is the answer before
 * this reader, never a wrong one. Undefined for any other source.
 */
export function inferredExtendedSource(
   def: unknown,
   modelDef: unknown,
): unknown {
   const ext = def as BaseEdgeDef | undefined;
   if (!ext || typeof ext !== "object" || ext.type !== "table") return;
   const own = typeof ext.sourceID === "string" ? ext.sourceID : undefined;
   if (own === undefined || typeof ext.extends === "string") return;
   if (typeof ext.referenceID === "string" && ext.referenceID !== own) return;
   const model = modelDef as BaseEdgeModel | undefined;
   const memoKey =
      modelDef && typeof modelDef === "object" ? modelDef : undefined;
   let memo = memoKey ? inferredMemo.get(memoKey) : undefined;
   if (!memo) {
      memo = { bases: new Map(), files: new ModelFiles(model) };
      if (memoKey) inferredMemo.set(memoKey, memo);
   }
   const { bases, files } = memo;
   if (bases.has(def)) return bases.get(def) ?? undefined;
   // Bases are declared strictly earlier, so the walk ends; a cycle reads as
   // no edge all the same.
   bases.set(def, null);
   const found = inferBase(ext, model, files);
   bases.set(def, found ?? null);
   return found;
}

function inferBase(
   ext: BaseEdgeDef,
   model: BaseEdgeModel | undefined,
   files: ModelFiles,
): BaseEdgeDef | undefined {
   const sameTable = modelSources(model)
      .filter(
         (b) =>
            b !== ext &&
            b.sourceID !== ext.sourceID &&
            b.type === "table" &&
            b.connection === ext.connection &&
            b.tablePath === ext.tablePath,
      )
      .map((b) => ({ def: b, order: orderOf(b, ext, files) }))
      .filter((b) => b.order !== "after");
   // An extension sharing its annotations object with an earlier source
   // declared none, and its base is among those sharers. Otherwise it holds a
   // fresh object of its own, whose `inherits` is its base's. (An unannotated
   // extension's `inherits` is its grandparent's, so the sharers decide first.)
   const sharers = sameTable.filter(
      (b) => b.def.annotations === ext.annotations,
   );
   const own = ext.annotations && typeof ext.annotations === "object";
   const inherits = own
      ? (ext.annotations as { inherits?: unknown }).inherits
      : undefined;
   const pool = (
      sharers.length > 0
         ? sharers
         : own
           ? sameTable.filter((b) => b.def.annotations === inherits)
           : []
   ).filter((b) => atMost(b.def, ext));
   // A source that would qualify but whose order is unknown might be the
   // base, or might make this extension's object its own: no edge.
   if (pool.some((b) => b.order === "unknown")) return undefined;
   const candidates = pool.map((b) => b.def);
   if (candidates.length === 0) return undefined;
   // The candidates no other candidate strictly holds.
   const maximal = candidates.filter(
      (c) => !candidates.some((o) => o !== c && atMost(c, o) && !atMost(o, c)),
   );
   if (maximal.length === 1) return maximal[0];
   // Alike candidates (each at most every other): the one the others are
   // built from, when there is exactly one.
   const alike = maximal.every((a) => maximal.every((b) => atMost(a, b)));
   if (!alike) return undefined;
   const roots = maximal.filter((c) =>
      maximal.every((o) => o === c || chainReaches(o, c, model)),
   );
   return roots.length === 1 ? roots[0] : undefined;
}

/** Whether `from`'s chain reaches `to`. */
function chainReaches(
   from: BaseEdgeDef,
   to: BaseEdgeDef,
   model: BaseEdgeModel | undefined,
): boolean {
   const seen = new Set<unknown>();
   let current: unknown = from;
   for (let hops = 0; current && hops < 64; hops++) {
      if (current === to) return true;
      if (seen.has(current)) return false;
      seen.add(current);
      current = nextSourceInChain(current, model);
   }
   return false;
}

/** The source `entry` of a model is, or that it runs over as a query. */
export function sourceRunOver(
   entry: object,
   modelDef: ModelDef,
): SourceDef | undefined {
   const { type, structRef } = entry as { type?: string; structRef?: unknown };
   const run =
      type !== "query"
         ? entry
         : typeof structRef === "string"
           ? modelDef.contents[structRef]
           : structRef;
   return run && isSourceDef(run as SourceDef) ? (run as SourceDef) : undefined;
}

/**
 * `roots` and every source their walks reach: the declaration each names
 * ({@link resolveDeclaredSource}) and the source each extends
 * ({@link resolveExtendedSource}), as well as what
 * {@link derivedStructsReachable} follows. For a reader asking which sources a
 * set of entry points reads, not which gates they inherit. Identity-guarded
 * against cycles.
 */
export function structsReachedFrom(
   roots: readonly SourceDef[],
   modelDef: ModelDef | undefined,
): SourceDef[] {
   const seen = new Set<SourceDef>(roots);
   const worklist: SourceDef[] = [...roots];
   for (let i = 0; i < worklist.length; i++) {
      const struct = worklist[i];
      const declared = resolveDeclaredSource(struct, modelDef);
      for (const next of [
         declared.kind === "resolved" ? declared.source : undefined,
         resolveExtendedSource(struct, modelDef),
         resolveQuerySourceBase(struct, modelDef),
         resolveCompositeResolvedBase(struct),
      ]) {
         if (!next || seen.has(next)) continue;
         seen.add(next);
         worklist.push(next);
      }
   }
   return worklist;
}

/**
 * The parameters an invocation binds to other than `declared`'s defaults:
 * `args` is the compiler's record of the call (a join's or an extension's
 * `arguments`, every parameter with its default filled in), `declared` the
 * parameterized source's own definition. A build, or a check, that reads
 * the source by its name reads it at those defaults, so with any other
 * argument it reads other rows than the invocation. Fail closed: an
 * argument whose value, or whose default, cannot be read counts as bound.
 */
export function argumentsOtherThanDefaults(
   args: unknown,
   declared: unknown,
): string[] {
   if (args === null || typeof args !== "object") return [];
   const parameters = (
      declared as
         | { parameters?: Record<string, { value?: unknown } | undefined> }
         | undefined
   )?.parameters;
   return Object.entries(args as Record<string, unknown>)
      .filter(([param, argument]) => {
         const fallback = parameters?.[param]?.value;
         const value = (argument as { value?: unknown } | undefined)?.value;
         return (
            fallback === undefined ||
            value === undefined ||
            irText(value) !== irText(fallback)
         );
      })
      .map(([param]) => param);
}

/**
 * {@link argumentsOtherThanDefaults} for the parameters `declared` itself
 * has. A call can bind others too, an extension's own
 * (`mid(q is 1) is s extend { … }`), which the rows of `declared` never read.
 */
export function ownArgumentsOtherThanDefaults(
   args: unknown,
   declared: unknown,
): string[] {
   const own = parametersOf(declared);
   return argumentsOtherThanDefaults(args, declared).filter((p) => p in own);
}

/**
 * The parameters `structs` bind to other than what `base` is read at, each
 * once: a source over `base` and every definition between the two
 * (`SourceMap.definitionsAbove`), since the compiler keeps no argument over a
 * second definition (`y is s(k is 'q') extend { … }`, `z is y`). `base` is read
 * at its own defaults, and, where it extends a call and has no parameter of
 * the name, at what that call binds. The compiler reads a parameter by its
 * name, so one a definition above declares with another default counts too.
 */
export function argumentsBoundOver(
   structs: readonly unknown[],
   base: unknown,
): string[] {
   const def = base as { parameters?: object; arguments?: object } | undefined;
   const atRows = { parameters: { ...def?.arguments, ...def?.parameters } };
   return [
      ...new Set(
         structs.flatMap((struct) => [
            ...argumentsOtherThanDefaults(
               (struct as { arguments?: unknown } | undefined)?.arguments,
               atRows,
            ),
            ...ownArgumentsOtherThanDefaults(parametersOf(struct), atRows),
         ]),
      ),
   ];
}

/** The parameters a source declares, by name; empty for one with none. */
export function parametersOf(def: unknown): Readonly<Record<string, unknown>> {
   const parameters = (def as { parameters?: unknown } | undefined)?.parameters;
   return parameters !== null && typeof parameters === "object"
      ? (parameters as Record<string, unknown>)
      : {};
}

/** The keys a compiled definition names another source by. */
export const SOURCE_NAMES = [
   "sourceID",
   "referenceID",
   "extends",
   "structRef",
] as const;

/**
 * Every place anything `root` reads binds arguments to a source, a join's
 * and a query's included, each with that source, and the names it reaches
 * sources by. A source named rather than written in place is `resolve`d.
 * A call's record has the defaults of its source filled in.
 */
export function sourceCallsFrom(
   root: unknown,
   resolve: (name: string) => readonly unknown[],
): { calls: { source: unknown; args: object }[]; named: Set<string> } {
   const calls: { source: unknown; args: object }[] = [];
   const call = (source: unknown, args: unknown) => {
      if (args !== null && typeof args === "object") {
         calls.push({ source, args });
      }
   };
   const named = new Set<string>();
   const seen = new Set<unknown>();
   const pending = [root];
   while (pending.length > 0) {
      const node = pending.pop();
      if (node === null || typeof node !== "object" || seen.has(node)) continue;
      seen.add(node);
      const def = node as Record<string, unknown>;
      call(node, def.arguments);
      call(
         typeof def.structRef === "string"
            ? resolve(def.structRef)[0]
            : def.structRef,
         def.sourceArguments,
      );
      for (const key of SOURCE_NAMES) {
         const name = def[key];
         if (typeof name !== "string" || named.has(name)) continue;
         named.add(name);
         pending.push(...resolve(name));
      }
      for (const value of Object.values(def)) pending.push(value);
   }
   return { calls, named };
}

/** An IR node as text, its source locations left out: equal when the nodes are. */
function irText(node: unknown): string {
   return JSON.stringify(node, (key, value) =>
      key === "at" || key === "location" ? undefined : value,
   );
}

/** A join a source declares, as its compiled field records it. */
export interface SourceJoin {
   /** The join's name on the source (`carriers` in `join_one: carriers …`). */
   name: string;
   /** `one`, `many` or `cross`. */
   relationship: "one" | "many" | "cross";
   /** The connection the joined source reads. */
   connection: string | undefined;
   /** The joined source's declaration, when it is a declared source. */
   sourceID: string | undefined;
   /** The joined source's primary key, when it has one. */
   primaryKey: string | undefined;
   /**
    * The arguments the join invokes its source with, by parameter name, as
    * the compiler records them (`join_one: j is s(p is 6)` gives `p`): every
    * parameter of a parameterized source, its default included when the
    * join writes none. Empty for a source with no parameters.
    */
   arguments: Readonly<Record<string, unknown>>;
   /**
    * The joined side's column the join is keyed on, when its condition is one
    * equality between a field of the joined source and an expression of the
    * joining one (`with` and the plain `on j.k = fk` both compile to it);
    * undefined for any other condition.
    */
   keyColumn: string | undefined;
   /**
    * The types {@link keyColumn}'s equality compares: the joined column's,
    * and the other side's ({@link joiningKeySide}); undefined when
    * `keyColumn` is.
    */
   keySides: { joined: KeyType | undefined; joining: KeySide } | undefined;
   /**
    * The join's condition read as a conjunction of key equalities, for
    * `inline=` alone ({@link joinKeyComponents}): one component per
    * `j.<column> = <joining side>` conjunct, in conjunct order, or the first
    * thing that keeps the condition from being one. A whole-`on:` single
    * equality gives the one component {@link keyColumn} names. Every other
    * reader keeps reading {@link keyColumn} and {@link baseKey}, which stay
    * undefined for a key of several columns.
    */
   keyComponents: JoinKeyComponents;
   /**
    * The joining source's own field the join is keyed on, when its condition
    * is one equality between a field of the joined source and one plain field
    * of the joining source (`join_one: carriers with carrier`, `on
    * carriers.code = carrier`); undefined for any other condition. Each row of
    * the joined source then meets the joining rows of one value of that
    * field, which is what lets a join-level aggregate be re-summed across
    * groups that keep it.
    */
   baseKey: string | undefined;
   /**
    * The source's other joins its condition reads, directly or through the
    * source's fields (`join_one: c on c.id = s.carrier` reads `s`), and
    * whether it reaches past one into a join of a joined source; undefined
    * when the compiler did not record what a field it reads uses. A join
    * whose condition reads a join_many is reached through that join_many.
    */
   condition: FieldJoinReads | undefined;
   /** The joined source's own fields, read-only. */
   fields: unknown[];
}

/**
 * One conjunct `j.<column> = <side>` of a join's condition: the joined
 * column, its field as the joined source declares it, and the types the
 * equality compares ({@link SourceJoin.keySides}'s, per conjunct).
 */
interface JoinKeyComponent {
   column: string;
   /** The joined source's field `column` names (its compiled IR). */
   joinedField: unknown;
   joined: KeyType | undefined;
   joining: KeySide;
   /** The joining source's field the other side names, when it is a plain field. */
   joiningField: unknown;
}

/**
 * Why a join's condition is not a conjunction of key equalities: an `or`
 * anywhere; a `not` or `!=`; a side that computes from the joined source
 * rather than naming one of its fields (`upper(j.c) = c`, `j.d::date = d`);
 * or any other term (a filter on one side, `j.a = j.b`, `>`, `is null`).
 * `reads` names the field paths the offending term reads, dotted, so a
 * message shows them and never a literal the author wrote.
 */
type KeyShapeProblem =
   | { shape: "or" }
   | { shape: "not"; reads: string[] }
   | { shape: "joined_expression"; reads: string[] }
   | { shape: "term"; reads: string[] };

/** {@link SourceJoin.keyComponents}. */
export type JoinKeyComponents =
   | { components: JoinKeyComponent[] }
   | { problem: KeyShapeProblem };

/** What one field's value reads through joins (see {@link fieldJoinUsage}). */
export interface FieldJoinReads {
   /** The source's own joins it reads, by name. */
   joins: ReadonlySet<string>;
   /** Whether it also reads through a join of a joined source (two hops or more). */
   nested: boolean;
}

interface IrField {
   name?: unknown;
   as?: unknown;
   join?: unknown;
   e?: unknown;
   connection?: unknown;
   sourceID?: unknown;
   primaryKey?: unknown;
   arguments?: unknown;
   onExpression?: unknown;
   fields?: unknown;
   refSummary?: { fieldUsage?: { path?: unknown }[] };
}

interface IrExpr {
   node?: unknown;
   path?: unknown;
   kids?: { left?: IrExpr; right?: IrExpr };
}

function fieldName(f: IrField): string | undefined {
   return typeof f.as === "string"
      ? f.as
      : typeof f.name === "string"
        ? f.name
        : undefined;
}

function isJoin(f: IrField | undefined): boolean {
   return f?.join === "one" || f?.join === "many" || f?.join === "cross";
}

/** Every field path an expression reads (`{node: "field", path}`), in order. */
function expressionPaths(e: unknown, out: unknown[][] = []): unknown[][] {
   if (Array.isArray(e)) {
      for (const k of e) expressionPaths(k, out);
   } else if (e && typeof e === "object") {
      const node = e as IrExpr;
      if (node.node === "field" && Array.isArray(node.path)) {
         out.push(node.path as unknown[]);
      }
      for (const v of Object.values(e)) {
         if (v && typeof v === "object") expressionPaths(v, out);
      }
   }
   return out;
}

/**
 * The one walk behind {@link sourceJoins} and {@link fieldJoinUsage}: what a
 * field of `def`, or a join's condition, reads through the source's joins.
 */
function joinReader(def: unknown) {
   const fields = ((def as { fields?: unknown[] } | undefined)?.fields ??
      []) as IrField[];
   const byName = new Map<string, IrField>();
   for (const f of fields) {
      const n = fieldName(f);
      if (n !== undefined) byName.set(n, f);
   }
   const memo = new Map<string, FieldJoinReads | undefined>();
   const joinedMemo = new Map<
      string,
      Map<string, FieldJoinReads | undefined>
   >();
   const stack = new Set<string>();

   /** Fold the reads of `paths` (relative to `def`) into one result. */
   const readsOf = (
      self: string,
      paths: readonly unknown[][],
   ): FieldJoinReads | undefined => {
      const joins = new Set<string>();
      let nested = false;
      for (const path of paths) {
         const head = path[0];
         if (typeof head !== "string" || head === self) continue;
         const target = byName.get(head);
         if (isJoin(target)) {
            // The join itself, and what its own condition reads.
            const via = visit(head);
            if (via === undefined) return undefined;
            for (const j of via.joins) joins.add(j);
            nested ||= via.nested;
            if (path.length > 2) {
               nested = true;
            } else if (typeof path[1] === "string") {
               // The joined field may read a join of its own source.
               let inner = joinedMemo.get(head);
               if (!inner) {
                  inner = fieldJoinUsage(target);
                  joinedMemo.set(head, inner);
               }
               const reads = inner.get(path[1]);
               if (reads === undefined && inner.has(path[1])) nested = true;
               else if (reads && (reads.joins.size > 0 || reads.nested)) {
                  nested = true;
               }
            }
            continue;
         }
         const reads = visit(head);
         if (reads === undefined) return undefined;
         for (const j of reads.joins) joins.add(j);
         nested ||= reads.nested;
      }
      return { joins, nested };
   };

   /** A join's condition: the other joins it reads (not the join itself). */
   const conditionOf = (name: string): FieldJoinReads | undefined => {
      const f = byName.get(name);
      if (!f || f.onExpression === undefined) {
         return { joins: new Set(), nested: false };
      }
      const paths = expressionPaths(f.onExpression);
      return readsOf(name, paths);
   };

   const visit = (name: string): FieldJoinReads | undefined => {
      if (memo.has(name)) return memo.get(name);
      const f = byName.get(name);
      if (!f) return { joins: new Set(), nested: false };
      if (stack.has(name)) return undefined;
      stack.add(name);
      let result: FieldJoinReads | undefined;
      if (isJoin(f)) {
         const condition = conditionOf(name);
         result = condition && {
            joins: new Set([name, ...condition.joins]),
            nested: condition.nested,
         };
      } else if (f.e === undefined) {
         // A column read from the table has no expression and reads no join.
         result = { joins: new Set(), nested: false };
      } else {
         const usage = f.refSummary?.fieldUsage;
         result = Array.isArray(usage)
            ? readsOf(
                 name,
                 usage.map((u) =>
                    Array.isArray(u.path) ? (u.path as unknown[]) : [],
                 ),
              )
            : undefined;
      }
      stack.delete(name);
      memo.set(name, result);
      return result;
   };

   return { fields, byName, visit, conditionOf, readsOf };
}

/** The joins `def` declares or inherits, in field order. */
export function sourceJoins(def: unknown): SourceJoin[] {
   const reader = joinReader(def);
   const out: SourceJoin[] = [];
   for (const f of reader.fields) {
      if (!isJoin(f)) continue;
      const name = fieldName(f);
      if (!name) continue;
      const keyColumn = joinKeyColumn(name, f.onExpression);
      const keySides =
         keyColumn === undefined
            ? undefined
            : joinKeySides(name, keyColumn, f, reader.byName);
      out.push({
         name,
         relationship: f.join as SourceJoin["relationship"],
         connection:
            typeof f.connection === "string" ? f.connection : undefined,
         sourceID: typeof f.sourceID === "string" ? f.sourceID : undefined,
         primaryKey:
            typeof f.primaryKey === "string" ? f.primaryKey : undefined,
         arguments:
            f.arguments && typeof f.arguments === "object"
               ? (f.arguments as Record<string, unknown>)
               : {},
         keyColumn,
         keySides,
         // A whole-`on:` single equality is its one component, built from
         // the same sides as `keySides`, so no reader of the components (a
         // key type or collation guard) can see a problem where the single
         // key is planned.
         keyComponents:
            keyColumn !== undefined && keySides !== undefined
               ? {
                    components: [
                       {
                          column: keyColumn,
                          joinedField: (Array.isArray(f.fields)
                             ? f.fields
                             : []
                          ).find((g) => fieldName(g as IrField) === keyColumn),
                          joined: keySides.joined,
                          joining: keySides.joining,
                          joiningField:
                             "field" in keySides.joining.label
                                ? reader.byName.get(
                                     keySides.joining.label.field,
                                  )
                                : undefined,
                       },
                    ],
                 }
               : joinKeyComponents(name, f, reader.byName),
         baseKey: joinBaseKey(name, f.onExpression),
         condition: reader.conditionOf(name),
         fields: Array.isArray(f.fields) ? f.fields : [],
      });
   }
   return out;
}

/**
 * The joined definition of the first join under `def`, at any depth, whose
 * joined source is the declaration `sourceID`: what the join holds of it (its
 * fields and filters, as the joining model compiled them). A model that
 * reaches a source only through a join (an index importing the file that
 * joins it) has no other definition of it. Undefined when no join reaches it.
 */
export function joinedDefinitionOf(
   def: unknown,
   sourceID: string,
   depth = 0,
): unknown {
   if (depth > 16) return undefined;
   const fields = ((def as { fields?: unknown[] } | undefined)?.fields ??
      []) as IrField[];
   for (const f of fields) {
      if (!isJoin(f)) continue;
      if ((f as { sourceID?: unknown }).sourceID === sourceID) return f;
      const deeper = joinedDefinitionOf(f, sourceID, depth + 1);
      if (deeper !== undefined) return deeper;
   }
   return undefined;
}

/** See {@link SourceJoin.keyColumn}. */
function joinKeyColumn(join: string, on: unknown): string | undefined {
   const expr = on as IrExpr | undefined;
   if (expr?.node !== "=") return undefined;
   const sides = [expr.kids?.left, expr.kids?.right];
   const isJoined = (e: IrExpr | undefined) =>
      e?.node === "field" &&
      Array.isArray(e.path) &&
      e.path.length === 2 &&
      e.path[0] === join &&
      typeof e.path[1] === "string";
   const joined = sides.filter(isJoined);
   if (joined.length !== 1) return undefined;
   const other = sides.find((s) => s !== joined[0]);
   if (expressionPaths(other).some((p) => p[0] === join)) return undefined;
   return (joined[0]?.path as string[])[1];
}

/** See {@link SourceJoin.keySides}. */
function joinKeySides(
   join: string,
   keyColumn: string,
   f: IrField,
   byName: ReadonlyMap<string, IrField>,
): NonNullable<SourceJoin["keySides"]> {
   const joinedField = (Array.isArray(f.fields) ? f.fields : []).find(
      (g) => fieldName(g as IrField) === keyColumn,
   );
   const expr = f.onExpression as IrExpr;
   const other = [expr.kids?.left, expr.kids?.right].find(
      (side) => !(Array.isArray(side?.path) && side?.path[0] === join),
   );
   return {
      joined: recordedKeyType(joinedField),
      joining: joiningKeySide(other, (n) => byName.get(n)),
   };
}

/**
 * {@link SourceJoin.keyComponents}: the condition flattened through `and`
 * and parentheses (`()`), each conjunct an equality with exactly one side a
 * field of the joined source (`[join, column]`) and the other reading no
 * field of it. An allowlist: any other node is a problem, so nothing that
 * lets one source row match two joined rows a grouping of the columns tells
 * apart (an `or`, a `not`, a `!=`, a filter on one side) passes as a key.
 */
function joinKeyComponents(
   join: string,
   f: IrField,
   byName: ReadonlyMap<string, IrField>,
): JoinKeyComponents {
   const on = f.onExpression;
   const dotted = (e: unknown) => [
      ...new Set(
         expressionPaths(e)
            .filter((p) => p.every((x) => typeof x === "string"))
            .map((p) => p.join(".")),
      ),
   ];
   if (on === undefined) return { problem: { shape: "term", reads: [] } };
   const conjuncts: IrExpr[] = [];
   const flatten = (e: IrExpr | undefined, depth: number): void => {
      if (!e) return;
      if (depth <= 64 && e.node === "and") {
         flatten(e.kids?.left, depth + 1);
         flatten(e.kids?.right, depth + 1);
      } else if (depth <= 64 && e.node === "()") {
         flatten((e as { e?: IrExpr }).e, depth + 1);
      } else {
         conjuncts.push(e);
      }
   };
   flatten(on as IrExpr, 0);
   const joinedFields = Array.isArray(f.fields) ? f.fields : [];
   const isJoined = (e: IrExpr | undefined) =>
      e?.node === "field" &&
      Array.isArray(e.path) &&
      e.path.length === 2 &&
      e.path[0] === join &&
      typeof e.path[1] === "string";
   const readsJoin = (e: unknown) =>
      expressionPaths(e).some((p) => p[0] === join);
   const components: JoinKeyComponent[] = [];
   for (const c of conjuncts) {
      // Only a conjunct that is itself an `or`: one inside a side's
      // expression (a `pick … when a or b`) is that side's value.
      if (c.node === "or") return { problem: { shape: "or" } };
      if (c.node === "not" || c.node === "!=") {
         return { problem: { shape: "not", reads: dotted(c) } };
      }
      if (c.node !== "=") {
         return { problem: { shape: "term", reads: dotted(c) } };
      }
      const sides = [c.kids?.left, c.kids?.right];
      const joined = sides.filter(isJoined);
      if (joined.length === 0) {
         return {
            problem: {
               shape: sides.some(readsJoin) ? "joined_expression" : "term",
               reads: dotted(c),
            },
         };
      }
      const other = sides.find((s) => s !== joined[0]);
      // `j.label = 'x'` reads no field of the joining source: a filter on
      // the joined source, not a key.
      if (
         joined.length > 1 ||
         readsJoin(other) ||
         expressionPaths(other).length === 0
      ) {
         return { problem: { shape: "term", reads: dotted(c) } };
      }
      const column = (joined[0]?.path as string[])[1];
      const joinedField = joinedFields.find(
         (g) => fieldName(g as IrField) === column,
      );
      const joining = joiningKeySide(other, (n) => byName.get(n));
      components.push({
         column,
         joinedField,
         joined: recordedKeyType(joinedField),
         joining,
         joiningField:
            "field" in joining.label
               ? byName.get(joining.label.field)
               : undefined,
      });
   }
   return components.length > 0
      ? { components }
      : { problem: { shape: "term", reads: [] } };
}

/** The distinct joined columns of a key's components, in conjunct order. */
export function keyColumnsOf(
   components: readonly JoinKeyComponent[],
): string[] {
   return [...new Set(components.map((c) => c.column))];
}

/** See {@link SourceJoin.baseKey}. */
function joinBaseKey(join: string, on: unknown): string | undefined {
   if (joinKeyColumn(join, on) === undefined) return undefined;
   const expr = on as IrExpr;
   const other = [expr.kids?.left, expr.kids?.right].find(
      (s) => !(Array.isArray(s?.path) && s?.path[0] === join),
   );
   return other?.node === "field" &&
      Array.isArray(other.path) &&
      other.path.length === 1 &&
      typeof other.path[0] === "string"
      ? other.path[0]
      : undefined;
}

/**
 * For each field of `def` that is not itself a join, the joins its value reads,
 * directly or through other fields of `def` (`dimension: a is carriers.name`
 * reads `carriers`; `dimension: b is upper(a)` reads it too), including the
 * joins a read join's condition reads (`c` keyed on `s.carrier` reads `s`), and
 * whether it reaches past one of them into a join of the joined source. A
 * field whose usage the compiler did not record reads `undefined`: unknown,
 * so a caller treats it as reading every join.
 */
export function fieldJoinUsage(
   def: unknown,
): Map<string, FieldJoinReads | undefined> {
   const reader = joinReader(def);
   const out = new Map<string, FieldJoinReads | undefined>();
   for (const f of reader.fields) {
      const n = fieldName(f);
      if (n === undefined || isJoin(f)) continue;
      out.set(n, reader.visit(n));
   }
   return out;
}

/**
 * The joins `def`'s own `where:` reads, directly or through its fields
 * (`where: segments.kind = 'p'`, or a dimension that reads one), with
 * `nested` set when one reaches past a join into a join of the joined
 * source; undefined when the compiler did not record what a field it reads
 * uses, so a caller treats it as reading every join.
 */
export function filterJoinReads(def: unknown): FieldJoinReads | undefined {
   const reader = joinReader(def);
   const filters = ((def as { filterList?: unknown[] } | undefined)
      ?.filterList ?? []) as { e?: unknown }[];
   const joins = new Set<string>();
   let nested = false;
   for (const f of filters) {
      const reads = reader.readsOf("", expressionPaths(f.e));
      if (reads === undefined) return undefined;
      for (const j of reads.joins) joins.add(j);
      nested ||= reads.nested;
   }
   return { joins, nested };
}

/**
 * Whether column `name` of `def` (a field with no expression of its own)
 * holds a value a query upstream computed through a join. The column is
 * followed up the source's chain by name, across a rename or an extension,
 * to a query-shaped source (`q is f -> { select: region is carriers.region }`)
 * whose pipeline computes it from a joined field, or from a field of its
 * input that reads through a join, at any stage. Such a query runs when a
 * table over it is built, so the table holds the joined value as of that
 * build.
 *
 * False for a column read from a table or SQL, for a computed field met
 * before any query (it is computed wherever the source is read), and where
 * the walk cannot follow the column (an output no stage names, a reference
 * the compiler did not record).
 */
export function columnComputedThroughJoin(
   def: unknown,
   name: string,
   modelDef: unknown,
): boolean {
   const fieldOf = (d: unknown, n: string): IrField | undefined =>
      (((d as { fields?: unknown[] } | undefined)?.fields ?? []) as IrField[])
         .filter((f) => fieldName(f) === n)
         .at(-1);
   // Each answer once per definition, name and side of a query: dimensions
   // that read each other in a diamond (`a2 is concat(a1, b1)`, `b2 is
   // concat(b1, a1)`) would otherwise be walked once per path, 2^N of them.
   // A walk still in progress reads false, which also ends a cycle.
   const memo = new Map<unknown, Map<string, boolean>>();
   const readers = new Map<unknown, ReturnType<typeof joinReader>>();
   const readerOf = (d: unknown) => {
      let reader = readers.get(d);
      if (!reader) {
         reader = joinReader(d);
         readers.set(d, reader);
      }
      return reader;
   };
   const walk = (
      d: unknown,
      n: string,
      pastQuery: boolean,
      depth: number,
   ): boolean => {
      let byName = memo.get(d);
      if (!byName) {
         byName = new Map();
         memo.set(d, byName);
      }
      const key = `${pastQuery ? "q" : "-"}:${n}`;
      const known = byName.get(key);
      if (known !== undefined) return known;
      byName.set(key, false);
      const result = walkOnce(d, n, pastQuery, depth);
      byName.set(key, result);
      return result;
   };
   const walkOnce = (
      d: unknown,
      n: string,
      pastQuery: boolean,
      depth: number,
   ): boolean => {
      if (depth > 64) return false;
      const f = fieldOf(d, n);
      if (!f || isJoin(f)) return false;
      if (f.e !== undefined) {
         // Computed where the source is read, unless a query past it ran it.
         if (!pastQuery) return false;
         const reads = readerOf(d).visit(n);
         if (reads === undefined || reads.nested || reads.joins.size > 0) {
            return true;
         }
         return (fieldNameReads(f) ?? []).some(
            (read) => read !== n && walk(d, read, true, depth + 1),
         );
      }
      const edge = sourceBaseEdge(d, modelDef);
      if (!edge?.def) return false;
      if (edge.hop !== "query") return walk(edge.def, n, pastQuery, depth + 1);
      const input = edge.def;
      const pipeline = (
         d as { query?: { pipeline?: { queryFields?: unknown[] }[] } }
      ).query?.pipeline;
      if (!Array.isArray(pipeline)) return false;
      // Output `out` of stage `k`: what it reads in the stage before, or, at
      // the first stage, in the query's input. Memoized like `walk`.
      const stages = new Map<string, boolean>();
      const stageReadsJoin = (k: number, out: string): boolean => {
         const key = `${k}:${out}`;
         const known = stages.get(key);
         if (known !== undefined) return known;
         stages.set(key, false);
         const result = stageOnce(k, out);
         stages.set(key, result);
         return result;
      };
      const stageOnce = (k: number, out: string): boolean => {
         const fields = pipeline[k]?.queryFields;
         if (!Array.isArray(fields)) return false;
         const qf = (fields as (IrField & { type?: unknown; path?: unknown })[])
            .filter((q) =>
               q.type === "fieldref" && Array.isArray(q.path)
                  ? q.path.at(-1) === out
                  : fieldName(q) === out,
            )
            .at(-1);
         if (!qf) return false;
         const paths: unknown[][] =
            qf.type === "fieldref" && Array.isArray(qf.path)
               ? [qf.path as unknown[]]
               : Array.isArray(qf.refSummary?.fieldUsage)
                 ? qf.refSummary.fieldUsage.map((u) =>
                      Array.isArray(u.path) ? (u.path as unknown[]) : [],
                   )
                 : expressionPaths(qf.e);
         return paths.some((path) => {
            const head = path[0];
            if (typeof head !== "string") return false;
            if (k > 0) return path.length === 1 && stageReadsJoin(k - 1, head);
            if (path.length > 1) return isJoin(fieldOf(input, head));
            return walk(input, head, true, depth + 1);
         });
      };
      return stageReadsJoin(pipeline.length - 1, n);
   };
   return walk(def, name, false, 0);
}

/**
 * The joined source of `join`, read as {@link sourceJoins} and
 * {@link fieldJoinUsage} read a declared source: its joins, and what each of
 * its fields reads through them.
 */
export function joinedSourceReads(join: SourceJoin): {
   joins: SourceJoin[];
   fieldJoins: Map<string, FieldJoinReads | undefined>;
} {
   const def = { fields: join.fields };
   return { joins: sourceJoins(def), fieldJoins: fieldJoinUsage(def) };
}
