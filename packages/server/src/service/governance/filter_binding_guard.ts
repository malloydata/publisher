// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Guards against a filter resolving to the WRONG field once a caller frees
 * up the name it was written against (`rename:`, or `except:`/`accept:` then
 * reusing the name). Malloy resolves a filter's field references by name,
 * late, against whatever struct it ends up on, and never re-checks them. See
 * `docs/authorize.md`.
 *
 * Covers grafted `#(access_filter)`/`#(authorize)` conditions
 * ({@link assertGraftedGateBindsToDeclaringSource}), inherited `where:` and
 * joined sources' filters ({@link assertInheritedSourceFiltersBind}), and
 * `#(filter)` injection (`Model.assertFilterAnnotationsBindToDeclaringSource`).
 * All reuse {@link assertFilterConditionBindsToDeclaringSource}.
 *
 * Also the bind guard: the served copy re-roots an author's source on its
 * stored table, and serves the re-root only with {@link proveReroot}'s proof
 * that it still reads what it was written against: every field the author's
 * has (the lost-fields check), each exactly as hidden ({@link keepsAccess}),
 * every given-reading `where:` term ({@link keepsGivenTerms}), every term the
 * re-root left as written ({@link keepsTermsAsWritten}), and no filtered
 * source held only as a join. {@link classificationNotKept} is its
 * `#(carries)` ceiling: no class the compile of record does not leak. A
 * failed proof leaves the source as written, answered live.
 *
 * "Identical field" means same `name`, `type`, and deep-equal `e`, ignoring
 * `annotations`, `accessModifier`, and `location`/`at`/`referencedAt` when the
 * value is a real `DocumentLocation` (all are also legal author names), and a
 * query source's per-compile `QuerySource-<uuid>` name. A join hop also
 * requires the same `join` and `matrixOperation` and deep-equal `onExpression`,
 * `filterList`, `parameters`, `arguments`, a query source's `query` and a
 * composite's `sources`, since same-table sources share a `name` and differ in
 * rows only through those. A joined composite that Malloy resolved to one
 * member is accepted only when the executed struct's own pre-resolution join
 * is that same composite ({@link isMalloyResolvedMember}); a member the caller
 * joined directly is refused. That acceptance is for inherited `where:` only: a
 * row-level gate or `#(filter)` dimension read through a joined composite stays
 * refused, because the member Malloy resolves depends on the caller's query. Locations from
 * different compiles are compared by canonical URL ({@link canonicalUrl}).
 * Fields are looked up by ACTIVE name ({@link activeName}).
 *
 * **The default is DENY.** Failing to resolve a declaring source or a field,
 * or hitting a walk bound, means "cannot prove this binds correctly". A
 * condition skips the check only when PROVEN to read no field
 * ({@link conditionReadsNoField}) or PROVEN to be the executed struct's own
 * fresh filter ({@link isOwnFreshFilter}), including an inline `where:` of the
 * query that built an anonymous query-source base.
 */

import {
   mkSourceID,
   parseSourceID,
   sourceNameIn,
} from "../core/source_identity";
import { rewrittenFileOf } from "../core/variant_copy";
import {
   isJoined,
   isSourceDef,
   type FieldDef,
   type FilterCondition,
   type ModelDef,
   type SourceDef,
} from "@malloydata/malloy";
import { ANCESTOR_WALK_MAX_DEPTH } from "./gate_plan";
import {
   inferredExtendedSource,
   resolveCompositeResolvedBase,
   resolveDeclaredSource,
   resolveExtendedSource,
   resolveQuerySourceBase,
} from "../model/ir/source_graph";
import { fileURLToPath, pathToFileURL } from "url";
import { findSourceByOwnAnnotationIdentity } from "./gate_classification";
import { parseAuthorizeAnnotation } from "./authorize";
import { ACCESS_FILTER_ROUTE } from "./authorize_routes";
import { sameNotePosition } from "../core/annotations/annotations";
import { hiddenAccess } from "../model/ir/compiled_model";
import type { InheritedFilterReason } from "../../inherited_filter_reasons";
import { errMessage } from "../../utils";
export { INHERITED_FILTER_REASONS } from "../../inherited_filter_reasons";

/**
 * The next struct back in a derivation chain, trying the same links the gate
 * walks use, nearest first: the `sourceRegistry` link
 * ({@link resolveDeclaredSource}), shared annotation notes
 * ({@link findSourceByOwnAnnotationIdentity}), then `query.structRef`
 * ({@link resolveQuerySourceBase}), which a `query_source`
 * (`Z is X -> {...}`) needs because it has no registry entry of its own.
 */
function nextDerivationLink(
   current: SourceDef,
   modelDef: ModelDef,
   seen: ReadonlySet<SourceDef>,
): SourceDef | undefined {
   const declared = resolveDeclaredSource(current, modelDef);
   if (declared.kind === "resolved" && !seen.has(declared.source)) {
      return declared.source;
   }
   if (declared.kind === "none") {
      const viaIdentity = findSourceByOwnAnnotationIdentity(
         current,
         modelDef,
         new Set(seen),
      );
      if (viaIdentity && !seen.has(viaIdentity)) return viaIdentity;
      const viaQuerySource = resolveQuerySourceBase(current, modelDef);
      if (viaQuerySource && !seen.has(viaQuerySource)) return viaQuerySource;
   }
   return undefined;
}

/**
 * The nearest struct back along {@link nextDerivationLink} from `start` (not
 * `start` itself) that satisfies `matches`, within ANCESTOR_WALK_MAX_DEPTH.
 */
function firstDerivationAncestor(
   start: SourceDef,
   modelDef: ModelDef,
   matches: (link: SourceDef) => boolean,
): SourceDef | undefined {
   let current = start;
   const seen = new Set<SourceDef>([start]);
   for (let depth = 0; depth < ANCESTOR_WALK_MAX_DEPTH; depth++) {
      const next = nextDerivationLink(current, modelDef, seen);
      if (!next) return undefined;
      if (matches(next)) return next;
      seen.add(next);
      current = next;
   }
   return undefined;
}

/** Duck-typed: Malloy does not re-export `RefSummary` from its root. */
interface FieldUsageEntryLike {
   path: readonly string[];
   at?: DocumentLocationLike;
}
export interface RefSummaryLike {
   fieldUsage?: readonly FieldUsageEntryLike[];
}

/** Walk bounds: large enough for any real model, small enough that a
 *  pathological or cyclic one fails closed instead of hanging. */
const MAX_CLOSURE_SIZE = 256;
/** How many declarations one condition's proof may visit in their own
 *  compiles: about one per file in a chain of imports. Past it, deny. */
const MAX_OWN_COMPILE_PROOFS = 256;
/** The number of joins from the entry source that any join walk follows. */
export const MAX_JOIN_RECURSION_DEPTH = 16;
/** The distinct join paths one join walk visits per entry source: bounds a fan-out that depth alone does not. */
export const MAX_JOIN_PATHS = 1024;

/** A field's visible name (`as`, else `name`), as Malloy's unexported
 *  `activeName`. `fieldUsage` paths use visible names, so matching `.name`
 *  alone would falsely deny every aliased join. */
function activeName(f: { name: string; as?: string }): string {
   return f.as ?? f.name;
}

/** Stripped everywhere by NAME: neither collides with a name-keyed record
 *  (`parameters`/`arguments`/a record-literal's `kids`) anywhere in the IR. */
const IGNORED_KEYS_BY_NAME = new Set(["annotations", "accessModifier"]);

/** Stripped only when the VALUE is a `DocumentLocation`: these are also legal
 *  author parameter/record-field names, and stripping those by key would make
 *  two different bindings compare equal. */
const SHAPE_CHECKED_KEYS = new Set(["location", "at", "referencedAt"]);

/** Records keyed by the author's own names, whose KEYS {@link strip} must keep. */
const NAME_KEYED_RECORD_KEYS = new Set([
   "parameters",
   "arguments",
   "sourceArguments",
]);

/** Malloy mints a fresh name for each compile of a query source. */
const MINTED_QUERY_SOURCE_NAME = /^QuerySource-[0-9a-f-]{36}$/;

function hasMintedQuerySourceName(v: unknown): boolean {
   const o = v as { type?: unknown; name?: unknown } | undefined;
   return (
      o?.type === "query_source" &&
      typeof o.name === "string" &&
      MINTED_QUERY_SOURCE_NAME.test(o.name)
   );
}

/** Structural match for `DocumentLocation`; no Expr or Parameter matches it. */
function isDocumentLocation(v: unknown): boolean {
   if (!v || typeof v !== "object") return false;
   const o = v as Record<string, unknown>;
   if (typeof o.url !== "string" || !o.range || typeof o.range !== "object") {
      return false;
   }
   const isPosition = (p: unknown): boolean =>
      !!p &&
      typeof p === "object" &&
      typeof (p as Record<string, unknown>).line === "number" &&
      typeof (p as Record<string, unknown>).character === "number";
   const range = o.range as Record<string, unknown>;
   return isPosition(range.start) && isPosition(range.end);
}

// Keyed on IR objects, which are never mutated in place (every graft clones first); an in-place edit would leave stale JSON.
const strippedJsonCache = new WeakMap<object, string>();

/** Structural equality ignoring metadata keys and the order of keys: a model read
 *  back from its save may hold them in another order than one just compiled. */
function deepEqualIgnoring(a: unknown, b: unknown): boolean {
   return strippedJson(a) === strippedJson(b);
}

function strippedJson(value: unknown): string {
   if (!value || typeof value !== "object") {
      return JSON.stringify(strip(value));
   }
   let json = strippedJsonCache.get(value);
   if (json === undefined) {
      json = JSON.stringify(strip(value));
      strippedJsonCache.set(value, json);
   }
   return json;
}

function strip(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(strip);
   if (value && typeof value === "object") {
      const obj = value as Record<string, unknown>;
      const mintedName = hasMintedQuerySourceName(obj);
      const out: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(obj).sort(byKey)) {
         if (
            NAME_KEYED_RECORD_KEYS.has(k) ||
            (k === "kids" && obj.node === "recordLiteral")
         ) {
            const record = (v && typeof v === "object" ? v : {}) as Record<
               string,
               unknown
            >;
            out[k] = Object.fromEntries(
               Object.entries(record)
                  .sort(byKey)
                  .map(([rk, rv]) => [rk, strip(rv)]),
            );
            continue;
         }
         if (IGNORED_KEYS_BY_NAME.has(k)) continue;
         if (k === "name" && mintedName) continue;
         if (SHAPE_CHECKED_KEYS.has(k) && isDocumentLocation(v)) continue;
         out[k] = strip(v);
      }
      return out;
   }
   return value;
}

function byKey([x]: [string, unknown], [y]: [string, unknown]): number {
   return x < y ? -1 : x > y ? 1 : 0;
}

type JoinedLike = Record<string, unknown>;

/** Whether `executed` is the member Malloy picked for the declared joined
 *  `composite`, not one the caller joined: the executed struct's own
 *  pre-resolution join (`unresolved`) is still that same composite. */
function isMalloyResolvedMember(
   composite: FieldDef | undefined,
   executed: FieldDef | undefined,
   unresolved: FieldDef | undefined,
): boolean {
   if (!composite || !executed || !unresolved) return false;
   const c = composite as unknown as JoinedLike;
   const u = unresolved as unknown as JoinedLike;
   return (
      isJoined(composite) &&
      isJoined(unresolved) &&
      isComposite(composite as SourceDef) &&
      !isComposite(executed as SourceDef) &&
      c.join === u.join &&
      // Malloy drops a resolved composite join's type, so it can only be read here.
      c.matrixOperation === u.matrixOperation &&
      // `sources` is undefined on a non-composite `unresolved`, so this also requires it to be a composite.
      deepEqualIgnoring(c.sources, u.sources)
   );
}

/** Whether `a` and `b` are the same field (see the module doc). An
 *  unresolved side is never identical: the field genuinely moved. */
function fieldsIdentical(
   a: FieldDef | undefined,
   b: FieldDef | undefined,
   resolvedMember = false,
): boolean {
   if (!a || !b) return false;
   const ja = a as unknown as JoinedLike;
   const jb = b as unknown as JoinedLike;
   const joined = isJoined(a) || isJoined(b);
   if (joined && (!isJoined(a) || !isJoined(b))) return false;
   if (!resolvedMember) {
      if (a.type !== b.type) return false;
      if (
         a.name !== b.name &&
         !(hasMintedQuerySourceName(a) && hasMintedQuerySourceName(b))
      ) {
         return false;
      }
   }
   if (!deepEqualIgnoring((a as { e?: unknown }).e, (b as { e?: unknown }).e))
      return false;
   if (joined) {
      if (ja.join !== jb.join) return false;
      // A resolved member has lost its join type; it was checked against the pre-resolution join.
      if (!resolvedMember && ja.matrixOperation !== jb.matrixOperation) {
         return false;
      }
      if (!deepEqualIgnoring(ja.onExpression, jb.onExpression)) return false;
      // A same-table sibling (`where:`, or different parameter bindings) keeps the joined struct's `name`.
      const rows = (j: JoinedLike) => ({
         filterList: j.filterList ?? [],
         parameters: j.parameters ?? {},
         arguments: j.arguments ?? {},
         sourceArguments: j.sourceArguments ?? {},
      });
      if (!deepEqualIgnoring(rows(ja), rows(jb))) return false;
      // A query source's name is minted per compile, so its `query` is its identity.
      if (a.type === "query_source" && !deepEqualIgnoring(ja.query, jb.query)) {
         return false;
      }
      if (
         isComposite(a as SourceDef) &&
         isComposite(b as SourceDef) &&
         !deepEqualIgnoring(ja.sources, jb.sources)
      ) {
         return false;
      }
   }
   return true;
}

/** Whether an expression tree contains a field reference anywhere. */
function expressionReadsField(e: unknown): boolean {
   if (Array.isArray(e)) return e.some(expressionReadsField);
   if (!e || typeof e !== "object") return false;
   if ((e as { node?: unknown }).node === "field") return true;
   return Object.values(e as Record<string, unknown>).some(
      expressionReadsField,
   );
}

/** Resolve a dotted field path (a join path, for a field reached through one
 *  or more joins) against one struct's own `fields`. `undefined` if any
 *  segment is missing, or an intermediate segment is not itself a join. */
function resolveFieldByPath(
   struct: SourceDef | undefined,
   path: readonly string[],
): FieldDef | undefined {
   let current: SourceDef | undefined = struct;
   let field: FieldDef | undefined;
   for (let i = 0; i < path.length; i++) {
      if (!current) return undefined;
      field = current.fields?.find((f) => activeName(f) === path[i]);
      if (!field) return undefined;
      if (i < path.length - 1) {
         if (!isJoined(field)) return undefined;
         current = field as unknown as SourceDef;
      }
   }
   return field;
}

/**
 * Whether `path` resolves to the same field in `declaring` as in `executed`.
 * Every hop is checked, not just the leaf: a join swapped partway down the
 * path is a divergence even when the leaf matches. `executedUnresolved` is
 * `executed` before Malloy resolved its joined composites to members.
 * `sameDefinition` also requires each hop to be declared at the same location
 * (url and range): an equal expression redefined in a derivation is not
 * the field the condition read. A resolved composite member carries its
 * member's location, and a nested member has none, so neither is compared.
 */
function fieldPathIdentical(
   declaring: SourceDef,
   executed: SourceDef,
   path: readonly string[],
   executedUnresolved?: SourceDef,
   sameDefinition = false,
): boolean {
   let dCur: SourceDef | undefined = declaring;
   let eCur: SourceDef | undefined = executed;
   let uCur: SourceDef | undefined = executedUnresolved;
   for (let i = 0; i < path.length; i++) {
      const name = path[i];
      const dField = dCur?.fields?.find((f) => activeName(f) === name);
      const eField = eCur?.fields?.find((f) => activeName(f) === name);
      const uField = uCur?.fields?.find((f) => activeName(f) === name);
      const resolvedMember = isMalloyResolvedMember(dField, eField, uField);
      if (!fieldsIdentical(dField, eField, resolvedMember)) return false;
      if (
         sameDefinition &&
         !resolvedMember &&
         dField?.location &&
         !sameLocation(dField.location, eField?.location)
      ) {
         return false;
      }
      if (i < path.length - 1) {
         if (!dField || !isJoined(dField) || !eField || !isJoined(eField)) {
            return false;
         }
         const declared = dField as unknown as SourceDef;
         const executedJoin = eField as unknown as SourceDef;
         uCur =
            uField && isJoined(uField)
               ? (uField as unknown as SourceDef)
               : undefined;
         dCur = resolvedMember
            ? withCompositeMembersResolved(declared, executedJoin, uCur)
            : declared;
         eCur = executedJoin;
      }
   }
   return true;
}

/** Where a field is read, and the definition whose own expression reads it; no `reader` for a `where:` or a join's ON. */
interface UsageSite {
   at?: DocumentLocationLike;
   reader?: FieldDef;
}

/**
 * Whether `field`, of `struct`, is located in the usage's file and defined
 * before it. A join is once it starts before (its own ON may read it). Any
 * other field that starts before is too, unless the usage is in its own
 * expression: a `where:` or an ON is in no field's, and a definition reads
 * from its own unless another starts between the two.
 */
function definedBefore(
   field: FieldDef | undefined,
   struct: SourceDef,
   { at, reader }: UsageSite,
): boolean {
   const loc = locationOf(field);
   if (!field || !loc || !at || !startsBy(loc, at)) return false;
   if (samePlace(loc, at)) return false;
   if (isJoined(field) || !reader) return true;
   return [reader, ...(struct.fields ?? [])].some((other) => {
      const start = locationOf(other);
      return !!start && startsAfter(start, loc) && startsBy(start, at);
   });
}

/**
 * Where `path` first stops being the declaring struct's own definition but is
 * a field the executed chain defined before the usage `at`. A top-level field
 * comes from the declaring source (and keeps its location) or from a layer of
 * this chain, and `except:` never brings one back, so a definition located
 * before `at` is the one the `where:` read. Hops after a join accepted this
 * way are not compared: a later `extend` can drop a joined field, never
 * replace one.
 */
function chainDefinedFrom(
   declaring: SourceDef,
   executed: SourceDef,
   path: readonly string[],
   site: UsageSite,
): number | undefined {
   let dCur: SourceDef | undefined = declaring;
   let eCur: SourceDef | undefined = executed;
   for (let i = 0; i < path.length; i++) {
      const dField = dCur?.fields?.find((f) => activeName(f) === path[i]);
      const eField = eCur?.fields?.find((f) => activeName(f) === path[i]);
      if (!eField) return undefined;
      // Malloy resolves a declared composite to a member, which only the full path check can tell from a swapped one.
      if (dField && isComposite(dField as SourceDef)) return undefined;
      const declared =
         !!dField &&
         fieldsIdentical(dField, eField) &&
         (!dField.location || sameLocation(dField.location, eField.location));
      if (!declared) {
         return definedBefore(eField, eCur as SourceDef, site) ? i : undefined;
      }
      if (i < path.length - 1) {
         if (!isJoined(dField) || !isJoined(eField)) return undefined;
         dCur = dField as unknown as SourceDef;
         eCur = eField as unknown as SourceDef;
      }
   }
   return undefined;
}

/**
 * Every field-usage path reachable from `refSummary`, resolved TRANSITIVELY
 * through `declaring`, following: a dimension's own expression (a filter on
 * `authorized` lists only `authorized`), each join's ON/`with`, and each
 * joined source's own `where:`. Returns `truncated` past
 * {@link MAX_CLOSURE_SIZE}, or `unrecordedJoin` for a join whose ON or
 * `where:` reads fields without a `refSummary`; the caller must deny on
 * either.
 *
 * With `executed`, a path whose hop `declaring` lacks or defines differently is
 * followed through the executed struct when {@link chainDefinedFrom} accepts it
 * (`ordered` maps that path to the first such hop), so the reads of a field
 * the chain defined are checked too, each against its own usage site.
 */
function fieldUsageClosure(
   declaring: SourceDef,
   refSummary: RefSummaryLike | undefined,
   executed?: SourceDef,
): {
   paths: string[][];
   ordered: Map<string[], number>;
   truncated: boolean;
   unrecordedJoin?: string;
} {
   const seen = new Set<string>();
   const paths: string[][] = [];
   const ordered = new Map<string[], number>();
   const queue: ({ path: string[] } & UsageSite)[] = (
      refSummary?.fieldUsage ?? []
   ).map((u: FieldUsageEntryLike) => ({ path: [...u.path], at: u.at }));
   while (queue.length > 0) {
      if (paths.length >= MAX_CLOSURE_SIZE) {
         return { paths, ordered, truncated: true };
      }
      const item = queue.shift();
      if (!item) break;
      const { path, at, reader } = item;
      const from = executed
         ? chainDefinedFrom(declaring, executed, path, { at, reader })
         : undefined;
      // Only a chain-defined read is judged per usage site; the rest dedups by path so the bound counts fields.
      const key = `${path.join("\u0000")}@${from !== undefined ? JSON.stringify([at, locationOf(reader)]) : ""}`;
      if (seen.has(key)) continue;
      seen.add(key);
      paths.push(path);
      if (from !== undefined) ordered.set(path, from);
      const structAt = (i: number) =>
         from !== undefined && i >= from ? executed : declaring;
      // Past an accepted join the joined struct is unchanged, so only a leaf accepted this way has reads of its own.
      const field =
         from === undefined || from === path.length - 1
            ? resolveFieldByPath(structAt(path.length - 1), path)
            : undefined;
      const nested = (field as { refSummary?: RefSummaryLike } | undefined)
         ?.refSummary;
      // A nested usage path is relative to the struct `field` lives on (the
      // join prefix of `path`), not to `declaring`; re-qualify it so every
      // queued path is `declaring`-relative.
      const prefix = path.slice(0, -1);
      for (const u of nested?.fieldUsage ?? []) {
         queue.push({
            path: [...prefix, ...u.path],
            at: u.at,
            // A join's own reads are its ON's.
            reader: field && !isJoined(field) ? field : undefined,
         });
      }
      // Each join on the way also reads its ON (relative to the struct that
      // declares it) and its own `where:` (relative to the joined struct):
      // rebinding either moves the row the path reaches without touching it.
      for (let i = 0; i < path.length - 1; i++) {
         if (from !== undefined && i > from) break;
         const join = resolveFieldByPath(structAt(i), path.slice(0, i + 1)) as
            | {
                 onExpression?: unknown;
                 refSummary?: RefSummaryLike;
                 filterList?: readonly {
                    refSummary?: RefSummaryLike;
                    e?: unknown;
                 }[];
              }
            | undefined;
         if (
            join &&
            !join.refSummary &&
            expressionReadsField(join.onExpression)
         ) {
            return {
               paths,
               ordered,
               truncated: false,
               unrecordedJoin: path.slice(0, i + 1).join("."),
            };
         }
         for (const u of join?.refSummary?.fieldUsage ?? []) {
            queue.push({ path: [...path.slice(0, i), ...u.path], at: u.at });
         }
         for (const condition of join?.filterList ?? []) {
            if (!condition.refSummary && expressionReadsField(condition.e)) {
               return {
                  paths,
                  ordered,
                  truncated: false,
                  unrecordedJoin: path.slice(0, i + 1).join("."),
               };
            }
            for (const u of condition.refSummary?.fieldUsage ?? []) {
               queue.push({
                  path: [...path.slice(0, i + 1), ...u.path],
                  at: u.at,
               });
            }
         }
      }
   }
   return { paths, ordered, truncated: false };
}

/** A composite's stand-in for a member's field: a `compositeField` expression,
 *  or, for a join, an empty composite carrying `onCompositeFieldUsage`. */
function isCompositePlaceholder(field: FieldDef): boolean {
   return (
      (field as { e?: { node?: unknown } }).e?.node === "compositeField" ||
      (isComposite(field as SourceDef) &&
         (field as { onCompositeFieldUsage?: unknown })
            .onCompositeFieldUsage !== undefined)
   );
}

function isComposite(struct: SourceDef | undefined): boolean {
   return (struct as { type?: string } | undefined)?.type === "composite";
}

/**
 * Every member of a composite, nested composites flattened in. THROWS past
 * {@link MAX_JOIN_RECURSION_DEPTH}: a truncated member list could leave the
 * member declaring a condition unseen, so an unprovable binding denies.
 */
function compositeMembers(
   composite: SourceDef,
   out: SourceDef[] = [],
   depth = 0,
): SourceDef[] {
   if (depth > MAX_JOIN_RECURSION_DEPTH) {
      throw new Error("composite nesting exceeded the resolution bound");
   }
   const members = (composite as { sources?: readonly SourceDef[] }).sources;
   for (const member of members ?? []) {
      out.push(member);
      if (isComposite(member)) compositeMembers(member, out, depth + 1);
   }
   return out;
}

/** Identity tells a member's field from a redefinition. The objects come
 *  from `composite`, compiled with `executed`; only leaves identical to a
 *  declaring leaf count, so a caller's `compose(...)` adds none. */
function withCompositeMembersResolved(
   declaring: SourceDef,
   executed: SourceDef,
   composite: SourceDef | undefined,
): SourceDef {
   if (!composite || !isComposite(declaring) || !isComposite(composite)) {
      return declaring;
   }
   const leaf = (member: SourceDef) => !isComposite(member);
   const declared = new Set(
      compositeMembers(declaring)
         .filter(leaf)
         .map((member) => strippedJson(member)),
   );
   const memberFields = new Set(
      compositeMembers(composite)
         .filter((member) => leaf(member) && declared.has(strippedJson(member)))
         .flatMap((member) => member.fields ?? []),
   );
   let resolved = false;
   const fields = (declaring.fields ?? []).map((field) => {
      if (!isCompositePlaceholder(field)) return field;
      const executedField = executed.fields?.find(
         (f) => activeName(f) === activeName(field),
      );
      if (!executedField || !memberFields.has(executedField)) return field;
      resolved = true;
      return executedField;
   });
   return resolved ? { ...declaring, fields } : declaring;
}

function membersDeclaringCondition(
   composite: SourceDef,
   condition: FilterCondition,
): SourceDef[] {
   return compositeMembers(composite).filter((member) =>
      member.filterList?.includes(condition),
   );
}

/**
 * Assert that `condition` (declared, or landed, against `declaringStruct`)
 * still reads the SAME fields when evaluated against `executedStruct`. Throws
 * a plain `Error` — never `AccessDeniedError` — so every call site decides
 * its own caller-facing message; the caller is expected to catch and deny.
 */
export function assertFilterConditionBindsToDeclaringSource(
   declaringStructAsWritten: SourceDef,
   executedStruct: SourceDef,
   condition: FilterCondition,
   executedUnresolved: SourceDef | undefined = undefined,
   sameDefinition = false,
): void {
   const declaringStruct = withCompositeMembersResolved(
      declaringStructAsWritten,
      executedStruct,
      executedUnresolved,
   );
   const { paths, ordered, truncated, unrecordedJoin } = fieldUsageClosure(
      declaringStruct,
      condition.refSummary,
      sameDefinition ? executedStruct : undefined,
   );
   if (truncated) {
      throw new Error(
         "a row-security filter's field-usage closure exceeded the resolution bound",
      );
   }
   if (unrecordedJoin) {
      throw new Error(
         `a row-security filter reaches through \`${unrecordedJoin}\`, whose ON or where: inputs are not recorded`,
      );
   }
   for (const path of paths) {
      // The closure already compared the hops before an accepted one, as the declaring source's own.
      if (ordered.has(path)) continue;
      if (
         !fieldPathIdentical(
            declaringStruct,
            executedStruct,
            path,
            executedUnresolved,
            sameDefinition,
         )
      ) {
         throw new Error(
            `a row-security filter references \`${path.join(".")}\`, which resolves to a different field on the executed source`,
         );
      }
   }
}

/**
 * The `#(filter)` analogue of {@link assertFilterConditionBindsToDeclaringSource}
 * for a bare dimension NAME. The transitive closure matters: for
 * `dimension: safe_col is val`, renaming `val` away leaves `safe_col`'s own
 * `.e` unchanged; only following into `val` catches the rebind.
 */
export function assertFilterDimensionBindsToDeclaringSource(
   declaringStruct: SourceDef,
   executedStruct: SourceDef,
   dimension: string,
): void {
   const { paths, truncated, unrecordedJoin } = fieldUsageClosure(
      declaringStruct,
      { fieldUsage: [{ path: [dimension] }] },
   );
   if (truncated) {
      throw new Error(
         "a #(filter) dimension's field-usage closure exceeded the resolution bound",
      );
   }
   if (unrecordedJoin) {
      throw new Error(
         `a #(filter) dimension reaches through \`${unrecordedJoin}\`, whose ON or where: inputs are not recorded`,
      );
   }
   for (const path of paths) {
      if (!fieldPathIdentical(declaringStruct, executedStruct, path)) {
         throw new Error(
            `a #(filter) dimension references \`${path.join(".")}\`, which resolves to a different field on the executed source`,
         );
      }
   }
}

/** Whether `a` sits strictly before `b` in a document. */
function isEarlierPosition(
   a: { line: number; character: number },
   b: { line: number; character: number },
): boolean {
   return a.line < b.line || (a.line === b.line && a.character < b.character);
}

/** Duck-typed `Note`/`AnnotationsDef`. */
interface NoteLike {
   text: string;
   at?: DocumentLocationLike;
}
interface AnnotationsDefLike {
   blockNotes?: readonly NoteLike[];
   notes?: readonly NoteLike[];
   inherits?: AnnotationsDefLike;
}

/** Every note at EVERY level of the `inherits` chain, own-level first.
 *  Malloy demotes inherited notes to `inherits` once a struct declares any
 *  annotation of its own, so top-level notes alone can miss the note that
 *  produced an inherited filter. Bounded so malformed IR cannot loop. */
function allAnnotationNotes(
   annotations: AnnotationsDefLike | undefined,
   depth = 0,
): NoteLike[] {
   if (!annotations || depth > ANCESTOR_WALK_MAX_DEPTH) return [];
   return [
      ...(annotations.blockNotes ?? []),
      ...(annotations.notes ?? []),
      ...allAnnotationNotes(annotations.inherits, depth + 1),
   ];
}

/** A struct's OWN-level notes only: widening to `inherits` would make every
 *  inheriting derivation look like the note's author. */
function ownLevelNotes(
   annotations: AnnotationsDefLike | undefined,
): NoteLike[] {
   return [...(annotations?.blockNotes ?? []), ...(annotations?.notes ?? [])];
}

/**
 * The top-level struct that ACTUALLY WROTE one of `notes`, by LOCATION (as
 * `source_extraction.ts`'s `considerNoteOwner`). Identity cannot tell the
 * declarer from an inheritor sharing the note by reference: an unannotated
 * derivation carries its base's note objects as its own.
 *
 * The writer is the EARLIEST source holding the note, which is sound only
 * when every source the note's file declares is in view. That holds in the
 * file this compile is of ({@link isThisCompilesFile}). An imported file may
 * be in `contents` only in part (`import { x } from "f"` brings `x` without
 * the base it derives from), so the earliest holder there may be a derivation
 * that shares the note, whose writer was never imported. For a note in another
 * file the writer is read from that file's own compile
 * ({@link findSiblingAnnotationDeclaringSource}), by position, or by the
 * local holder's namesake when this compile read a rewritten text of the file
 * ({@link namesakeWriter}). With no compile of that file, the local holder is
 * kept only when it provably did not take the note from its base
 * ({@link mayShareBaseNote}). Anything else resolves to nothing, and the
 * caller denies.
 *
 * Each note is resolved independently: positions are only comparable among
 * candidates for the SAME note, which share a file; two notes may resolve in
 * different files.
 */
function findNoteOwner(
   notes: readonly NoteLike[],
   modelDef: ModelDef,
   resolveSibling: SiblingModelDefResolver | undefined,
): SourceDef | undefined {
   for (const note of notes) {
      const owner = noteWriter(note, modelDef, resolveSibling);
      if (owner) return owner;
   }
   return undefined;
}

/** {@link findNoteOwner} for one note. */
function noteWriter(
   note: NoteLike,
   modelDef: ModelDef,
   resolveSibling: SiblingModelDefResolver | undefined,
): SourceDef | undefined {
   const at = note.at;
   if (!at) return undefined;
   const local = earliestSource(modelDef, canonicalUrl(at.url), (value) =>
      ownLevelNotes(value.annotations).includes(note),
   );
   if (isThisCompilesFile(at.url, modelDef)) return local;
   if (resolveSibling?.(canonicalUrl(at.url))) {
      const writer = findSiblingAnnotationDeclaringSource(note, resolveSibling);
      if (writer) {
         // This compile's own copy of the writer, when it imported it.
         return local && sameLocation(local.location, writer.location)
            ? local
            : writer;
      }
      // That file's compile holds no note here: this compile read another
      // text of it (a served copy's or a rollup's rewrite). The writer is
      // read from the local holder's namesake there.
      return local ? namesakeWriter(local, note, resolveSibling) : undefined;
   }
   // No compile of that file (a Model outside a Package): the earliest local
   // holder, only when it provably did not take the note from its base.
   return local && !mayShareBaseNote(local, note, modelDef) ? local : undefined;
}

/**
 * The writer of `note` for a holder in a rewritten text of its file, where
 * positions no longer line up. `struct`'s namesake is read from the own compile of
 * the file that declares it, which its `sourceID` names and its `location` may not: a
 * plain rename (`source: here is again`) keeps the location of what it renames, in
 * whatever file that is. The namesake's note of the same text says where it was
 * written, and the writer is the earliest source that holds it in the own compile of
 * that file. `struct` itself when that is the namesake; undefined when there is no
 * namesake or no such note.
 */
function namesakeWriter(
   struct: SourceDef,
   note: NoteLike,
   resolveSibling: SiblingModelDefResolver,
): SourceDef | undefined {
   // By the name the source was DECLARED under in its own file, never the
   // key this compile holds it under: an importer may alias a derivation to
   // the name of the source that wrote its filter.
   const declared = parseSourceID(struct.sourceID);
   const twin =
      declared &&
      resolveSibling(canonicalUrl(declared.url))?.contents[declared.name];
   if (
      !twin ||
      !isSourceDef(twin) ||
      !twin.location ||
      twin.sourceID !== struct.sourceID
   ) {
      return undefined;
   }
   const ofText = (notes: NoteLike[]) =>
      notes.filter(({ text }) => text === note.text);
   const own = ofText(ownLevelNotes(twin.annotations));
   // None: the rewrite wrote on its source a note the namesake only inherits
   // (a rollup variant writes every entry-point gate on the source it
   // redeclares). Its writer is the source the namesake inherits it from.
   const same =
      own.length > 0 ? own : ofText(allAnnotationNotes(twin.annotations));
   // Two notes of the same text on one source cannot be told apart.
   if (same.length !== 1) return undefined;
   const writer = findSiblingAnnotationDeclaringSource(same[0], resolveSibling);
   return writer === twin ? struct : writer;
}

/**
 * Whether `struct` may carry `note` only because the source it extends does:
 * it extends a source this compile does not hold (a selective import left it
 * out), or one whose own notes hold the same note object.
 */
function mayShareBaseNote(
   struct: SourceDef,
   note: NoteLike,
   modelDef: ModelDef,
): boolean {
   if ((struct as { extends?: unknown }).extends === undefined) return false;
   const base = resolveExtendedSource(struct, modelDef);
   return !base || ownLevelNotes(base.annotations).includes(note);
}

/**
 * Whether `struct` is the source that wrote one of `notes` (its own-level
 * notes), not one sharing them by reference: what a structural walk may stop
 * at. Same rule as {@link findNoteOwner}.
 */
function wroteOneOf(
   struct: SourceDef,
   notes: readonly NoteLike[],
   modelDef: ModelDef,
   resolveSibling: SiblingModelDefResolver | undefined,
): boolean {
   return notes.some((note) => {
      const writer = noteWriter(note, modelDef, resolveSibling);
      return (
         !!writer &&
         (writer === struct || sameLocation(writer.location, struct.location))
      );
   });
}

/** Whether `url` is the file `modelDef` was compiled from (its `modelID`). */
function isThisCompilesFile(url: string, modelDef: ModelDef): boolean {
   const modelId = (modelDef as { modelID?: string }).modelID;
   return !!modelId && canonicalUrl(modelId) === canonicalUrl(url);
}

/** The `contents` source declared earliest in `url` that `holds`. */
function earliestSource(
   modelDef: ModelDef,
   url: string,
   holds: (value: SourceDef) => boolean,
): SourceDef | undefined {
   let best: SourceDef | undefined;
   for (const value of Object.values(modelDef.contents)) {
      if (!isSourceDef(value) || !value.location) continue;
      if (canonicalUrl(value.location.url) !== url) continue;
      if (!holds(value)) continue;
      if (
         !best?.location ||
         isEarlierPosition(
            value.location.range.start,
            best.location.range.start,
         )
      ) {
         best = value;
      }
   }
   return best;
}

/**
 * Whether `note` is an `#(access_filter)` row-filter annotation, the only kind
 * the owner search may consider, because the owner it finds is where a
 * grafted ROW FILTER was written. A derived source's own render tag or
 * `#(doc)` would otherwise resolve as the "owner" and make a cross-file
 * misbind look self-contained, and so would an `#(authorize)` lock: a lock
 * written on the entry point, or on any source nearer than the filter, is not
 * where the filter was written, and taking it as the owner compares a rebound
 * source with itself. A malformed annotation is just not a gate note here;
 * load-time validation refuses it elsewhere.
 */
function isRowFilterNote(note: NoteLike): boolean {
   try {
      return parseAuthorizeAnnotation(note.text)?.route === ACCESS_FILTER_ROUTE;
   } catch {
      return false;
   }
}

/**
 * The struct that declared `struct`'s row filter: {@link findNoteOwner} over its
 * row-filter notes at every level, then the structural walk
 * ({@link nextDerivationLink}; a `query_source` has no `annotations` at all),
 * then a sibling compile ({@link findSiblingAnnotationDeclaringSource}), then the
 * composite member Malloy resolved.
 */
function findAnnotationDeclaringSource(
   struct: SourceDef,
   modelDef: ModelDef,
   resolveSibling?: SiblingModelDefResolver,
): SourceDef | undefined {
   const notes = allAnnotationNotes(struct.annotations).filter(isRowFilterNote);
   const viaNotes = findNoteOwner(notes, modelDef, resolveSibling);
   if (viaNotes) return viaNotes;
   const owns = (link: SourceDef) =>
      ownsRowFilterNote(link, modelDef, resolveSibling);
   const ancestor = firstDerivationAncestor(struct, modelDef, owns);
   if (ancestor) return ancestor;
   for (const note of notes) {
      const sibling = findSiblingAnnotationDeclaringSource(
         note,
         resolveSibling,
      );
      if (sibling) return sibling;
   }
   // A composite entry point (`comp is compose(a, b) -> {...}`) never carries
   // the gate note: Malloy resolves one concrete member, whose own
   // annotations entry-point gate collection reads.
   return findCompositeMemberDeclaringSource(struct, modelDef, resolveSibling);
}

/**
 * Whether the struct that declared `struct`'s row filter can be resolved IN
 * `modelDef`: the check {@link assertGraftedGateBindsToDeclaringSource} makes
 * before it grafts, so a candidate compile (the served copy) can decline a
 * query whose gate would deny there, and the next candidate answers it. Takes
 * the same `resolveSibling` the governor's check does, so the two agree on a
 * filter written in an imported file; a declarer found only in that file's
 * own compile (this one imported a derivation without it) does not count,
 * since the copy's re-rooted fields would be compared with the author's.
 */
export function gateDeclaringSourceResolves(
   struct: SourceDef,
   modelDef: ModelDef,
   resolveSibling?: SiblingModelDefResolver,
): boolean {
   const declaring = findAnnotationDeclaringSource(
      struct,
      modelDef,
      resolveSibling,
   );
   if (!declaring) return false;
   const url = declaring.location?.url;
   const fileModelDef =
      url !== undefined && !isThisCompilesFile(url, modelDef)
         ? resolveSibling?.(canonicalUrl(url))
         : undefined;
   return (
      !fileModelDef || !Object.values(fileModelDef.contents).includes(declaring)
   );
}

/**
 * Whether `struct` itself, not an ancestor, WROTE a row-filter note: carrying
 * one is not enough, since an unannotated derivation carries its base's.
 */
function ownsRowFilterNote(
   struct: SourceDef,
   modelDef: ModelDef,
   resolveSibling: SiblingModelDefResolver | undefined,
): boolean {
   return wroteOneOf(
      struct,
      ownLevelNotes(struct.annotations).filter(isRowFilterNote),
      modelDef,
      resolveSibling,
   );
}

/**
 * The declaring struct for a gate reachable only through the composite member
 * Malloy resolved `struct` against (undefined for a non-composite entry
 * point). Runs the same own-notes-then-structural-walk search from the
 * member, which may itself be a further derivation.
 */
function findCompositeMemberDeclaringSource(
   struct: SourceDef,
   modelDef: ModelDef,
   resolveSibling: SiblingModelDefResolver | undefined,
): SourceDef | undefined {
   const member = resolveCompositeResolvedBase(struct);
   if (!member) return undefined;
   const owns = (link: SourceDef) =>
      ownsRowFilterNote(link, modelDef, resolveSibling);
   if (owns(member)) return member;
   return firstDerivationAncestor(member, modelDef, owns);
}

/**
 * The `#(filter)` analogue of {@link findAnnotationDeclaringSource}, narrowed
 * to the note that produced `filter`. Needed because `filterMap` keys every
 * inheriting derivation too, and comparing a derived source to itself would
 * always look identical. Matches notes by PARSED definition, since the caller
 * holds only the `FilterDefinition`.
 */
export function findFilterAnnotationDeclaringSource(
   struct: SourceDef,
   modelDef: ModelDef,
   filter: {
      readonly name: string;
      readonly dimension: string;
      readonly type: string;
   },
   parseAnnotation: (text: string) => {
      name: string;
      dimension: string;
      type: string;
   } | null,
   resolveSibling?: SiblingModelDefResolver,
): SourceDef | undefined {
   const matches = (notes: readonly NoteLike[]) =>
      notes.filter((note) => {
         let parsed: { name: string; dimension: string; type: string } | null;
         try {
            parsed = parseAnnotation(note.text);
         } catch {
            return false;
         }
         return (
            !!parsed &&
            parsed.dimension === filter.dimension &&
            parsed.type === filter.type &&
            parsed.name === filter.name
         );
      });
   const matched = matches(allAnnotationNotes(struct.annotations));
   const viaNotes = findNoteOwner(matched, modelDef, resolveSibling);
   if (viaNotes) return viaNotes;
   const ancestor = firstDerivationAncestor(struct, modelDef, (link) =>
      wroteOneOf(
         link,
         matches(ownLevelNotes(link.annotations)),
         modelDef,
         resolveSibling,
      ),
   );
   if (ancestor) return ancestor;
   for (const note of matched) {
      const sibling = findSiblingAnnotationDeclaringSource(
         note,
         resolveSibling,
      );
      if (sibling) return sibling;
   }
   return undefined;
}

/**
 * Assert that a GRAFTED `#(access_filter)`/`#(authorize)` condition binds to
 * the same fields at `executedStruct` as at the struct whose annotation wrote
 * it. A grafted condition is compiled fresh, so there is no shared object to
 * walk back through; the declarer is found by {@link findAnnotationDeclaringSource}.
 *
 * Always compares, even with no visible derivation: struct instances are
 * never reference-equal across compiles, and a shortcut loose enough to fire
 * there would also skip the misbindable case. THROWS when the entry point or
 * its declarer cannot be resolved: an unprovable gate denies.
 */
export function assertGraftedGateBindsToDeclaringSource(
   entryPointStruct: SourceDef | undefined,
   executedStruct: SourceDef,
   condition: FilterCondition,
   modelDef: ModelDef,
   resolveSibling?: SiblingModelDefResolver,
): void {
   if (!entryPointStruct) {
      throw new Error(
         "a row-security gate's entry point could not be resolved",
      );
   }
   const declaring = findAnnotationDeclaringSource(
      entryPointStruct,
      modelDef,
      resolveSibling,
   );
   if (!declaring) {
      throw new Error(
         "a row-security gate's declaring source could not be resolved",
      );
   }
   assertFilterConditionBindsToDeclaringSource(
      declaring,
      executedStruct,
      condition,
   );
}

/**
 * When a grafted gate's condition already reads another field than the one
 * it was written against on `modelSite`, the graft target as the model
 * itself compiled it (so the model's own `rename:`, `except:` or
 * redefinition moved it, not the caller's text): that refusal, carrying the
 * condition's text and its declaring source for the log. Undefined when the
 * model's own compile binds it, or fails for any other reason: the gate's
 * own denial stands.
 */
export function graftedGateRebindByModel(
   entryPointStruct: SourceDef | undefined,
   modelSite: SourceDef,
   condition: FilterCondition,
   modelDef: ModelDef,
   resolveSibling?: SiblingModelDefResolver,
): InheritedFilterUnverifiedError | undefined {
   if (!entryPointStruct) return undefined;
   const declaring = findAnnotationDeclaringSource(
      entryPointStruct,
      modelDef,
      resolveSibling,
   );
   if (!declaring) return undefined;
   try {
      assertFilterConditionBindsToDeclaringSource(
         declaring,
         modelSite,
         condition,
      );
   } catch (err) {
      const refusal = InheritedFilterUnverifiedError.of(
         err,
         condition,
         declaring,
      );
      return refusal.reason === "redefined_field" ? refusal : undefined;
   }
   return undefined;
}

/**
 * The names among `names` that `struct` defines otherwise than the source
 * that declared its row filter does: the fields an inherited `#(access_filter)`
 * would read differently on `struct` (an `extend` that redefines, renames
 * away, or excepts and re-adds one), which live refuses as
 * `redefined_field`. A name neither defines is not reported. Undefined when
 * the declaring source cannot be resolved in `modelDef`. A planner asks it
 * by name before a gate's compiled condition exists, so it refuses what the
 * governor's proof would deny live.
 */
export function rowFilterFieldsRedefined(
   struct: SourceDef,
   modelDef: ModelDef,
   names: readonly string[],
   resolveSibling?: SiblingModelDefResolver,
): string[] | undefined {
   const declaring = findAnnotationDeclaringSource(
      struct,
      modelDef,
      resolveSibling,
   );
   if (!declaring) return undefined;
   if (declaring === struct) return [];
   return names.filter((name) => {
      const inDeclaring = declaring.fields?.some((f) => activeName(f) === name);
      const inStruct = struct.fields?.some((f) => activeName(f) === name);
      if (!inDeclaring && !inStruct) return false;
      return !fieldPathIdentical(declaring, struct, [name]);
   });
}

/** Duck-typed `DocumentLocation`. */
export interface DocumentLocationLike {
   url: string;
   range: {
      start: { line: number; character: number };
      end: { line: number; character: number };
   };
}

/** Malloy records an imported file's URL as written (`a[1].malloy`) but the package's own compile percent-encodes it by `pathToFileURL`'s rules, so cross-compile comparisons need that one spelling. */
function canonicalUrl(url: string): string {
   try {
      return url.startsWith("file:")
         ? pathToFileURL(fileURLToPath(url)).href
         : new URL(url).href;
   } catch {
      return url;
   }
}

function samePosition(a: NoteLike["at"] & {}, b: NoteLike["at"] & {}): boolean {
   return sameNotePosition(
      { ...a, url: canonicalUrl(a.url) },
      { ...b, url: canonicalUrl(b.url) },
   );
}

function sameLocation(
   a: DocumentLocationLike | undefined,
   b: DocumentLocationLike | undefined,
): boolean {
   return (
      !!a &&
      !!b &&
      canonicalUrl(a.url) === canonicalUrl(b.url) &&
      JSON.stringify(a.range) === JSON.stringify(b.range)
   );
}

function locationOf(value: unknown): DocumentLocationLike | undefined {
   return (value as { location?: DocumentLocationLike } | undefined)?.location;
}

/**
 * Whether `a` starts no later than `b`, in the same file. Every order here is
 * one of STARTS: Malloy counts an `end` otherwise than a `start`, so an `end`
 * may be short of the text or at the end of the file, and says nothing of
 * what a span holds.
 */
function startsBy(a: DocumentLocationLike, b: DocumentLocationLike): boolean {
   return (
      canonicalUrl(a.url) === canonicalUrl(b.url) &&
      !isEarlierPosition(b.range.start, a.range.start)
   );
}

function startsAfter(
   a: DocumentLocationLike,
   b: DocumentLocationLike,
): boolean {
   return startsBy(b, a) && !startsBy(a, b);
}

function samePlace(a: DocumentLocationLike, b: DocumentLocationLike): boolean {
   return startsBy(a, b) && startsBy(b, a);
}

/**
 * Whether a source, named query or `run:` of `modelDef` starts after `from`
 * and no later than `at`. A `run:` over a named query (`run: q -> {...}`)
 * keeps that query's location, so it adds no start of its own.
 */
function statementStartsBetween(
   modelDef: ModelDef | undefined,
   from: DocumentLocationLike,
   at: DocumentLocationLike,
): boolean {
   return [
      ...Object.values(modelDef?.contents ?? {}),
      ...(modelDef?.queryList ?? []),
   ].some((statement) => {
      const start = locationOf(statement);
      return !!start && startsAfter(start, from) && startsBy(start, at);
   });
}

/**
 * Whether the text at `at`, which a query or a declared source located at
 * `outer` reads, is written in it: it starts no earlier, and no other
 * statement starts between. A file declares what it reads first, so what
 * such an owner reads from its own file is either before its start or in it,
 * also where `modelDef` holds only part of the file.
 */
function writtenIn(
   outer: DocumentLocationLike,
   at: DocumentLocationLike,
   modelDef: ModelDef | undefined,
): boolean {
   return startsBy(outer, at) && !statementStartsBetween(modelDef, outer, at);
}

/**
 * The source declaration `at` is written in ({@link writtenIn}). The last
 * resort for an unannotated `where:` inherited through a MODIFIED derivation,
 * which keeps no registry link and no note to match; but the condition's field
 * references keep the location they were parsed at, inside the `source:`
 * block that wrote them. The caller still requires the candidate's
 * `filterList` to contain the condition, so position alone never decides.
 */
function findConditionOriginByLocation(
   modelDef: ModelDef,
   at: DocumentLocationLike,
): SourceDef | undefined {
   let last: SourceDef | undefined;
   for (const value of Object.values(modelDef.contents)) {
      if (!isSourceDef(value) || !value.location) continue;
      if (!startsBy(value.location, at)) continue;
      if (!last?.location || startsAfter(value.location, last.location)) {
         last = value;
      }
   }
   return last?.location && writtenIn(last.location, at, modelDef)
      ? last
      : undefined;
}

/**
 * Resolves the `ModelDef` the package compiled for a `file://` URL (every
 * served file is its own `Model`). Covers ancestors a selective import or a
 * per-cell compile left out of `modelDef.contents`. Wired by
 * `Package.applySiblingModelResolverToModels`; a Model outside a Package has
 * none, so resolution misses and the check denies.
 */
export type SiblingModelDefResolver = (url: string) => ModelDef | undefined;

/**
 * The declaring struct for a condition's location `at`, found by
 * position in the sibling compile. The binding check that follows
 * compares fields structurally, so a wrong candidate just fails to bind.
 */
function findSiblingDeclaringSource(
   at: DocumentLocationLike | undefined,
   resolveSibling: SiblingModelDefResolver | undefined,
): SourceDef | undefined {
   if (!at || !resolveSibling) return undefined;
   const siblingModelDef = resolveSibling(canonicalUrl(at.url));
   if (!siblingModelDef) return undefined;
   return findConditionOriginByLocation(siblingModelDef, at);
}

/**
 * The declaring struct for an ANNOTATION note in the sibling compile. A note
 * sits before its `source:` (so {@link writtenIn} does not apply) and object
 * identity never matches across compiles, but the parse is deterministic, so
 * the struct whose own-level notes include one at the same position wrote it.
 */
function findSiblingAnnotationDeclaringSource(
   note: NoteLike | undefined,
   resolveSibling: SiblingModelDefResolver | undefined,
): SourceDef | undefined {
   if (!note?.at || !resolveSibling) return undefined;
   const at = note.at;
   const url = canonicalUrl(at.url);
   const siblingModelDef = resolveSibling(url);
   if (!siblingModelDef) return undefined;
   // The earliest holder: a derivation in that file shares the note too. The
   // same text as well as the same position, so a compile of another layout
   // of the file cannot match an unrelated note that lands there.
   return earliestSource(siblingModelDef, url, (value) =>
      ownLevelNotes(value.annotations).some(
         (candidate) =>
            candidate.text === note.text &&
            !!candidate.at &&
            samePosition(candidate.at, at),
      ),
   );
}

/** Where `condition`'s first field reference was parsed. Any one entry is
 *  enough: a condition is authored as one expression in one place. */
function firstFieldUsageLocation(
   condition: FilterCondition,
): DocumentLocationLike | undefined {
   const refSummary = (condition as { refSummary?: RefSummaryLike }).refSummary;
   const first = refSummary?.fieldUsage?.[0] as
      | { at?: DocumentLocationLike }
      | undefined;
   return first?.at;
}

/** Same declaration, not merely the same object: a registry-reference copy
 *  shares its original's `sourceID`, location, `filterList` and `fields`
 *  elements, while any modification replaces or adds at least one of them. */
export function isSameDeclaration(a: SourceDef, b: SourceDef): boolean {
   if (a === b) return true;
   const sameElements = (x?: readonly unknown[], y?: readonly unknown[]) =>
      (x?.length ?? 0) === (y?.length ?? 0) &&
      (x ?? []).every((e, i) => e === (y as readonly unknown[])[i]);
   const sourceId = (s: SourceDef) => (s as { sourceID?: string }).sourceID;
   return (
      sourceId(a) !== undefined &&
      sourceId(a) === sourceId(b) &&
      !!a.location &&
      !!b.location &&
      a.location.url === b.location.url &&
      JSON.stringify(a.location.range) === JSON.stringify(b.location.range) &&
      sameElements(a.filterList, b.filterList) &&
      sameElements(a.fields, b.fields)
   );
}

/**
 * The genuine bases of `current` in this compile, nearest first: the registry
 * link ({@link resolveDeclaredSource}: a rename's referent, or a copy's own
 * declaration), a query or SQL extension's `extends`, a query source's
 * `query.structRef`, a table extension's inferred base
 * ({@link inferredExtendedSource}), and, for an inline `X extend {...}`
 * (which has no sourceID and keeps X's location), the named source declared
 * at that location. Never a source that merely shares an annotation object:
 * a sibling built from the same base shares those too, and comparing against
 * a sibling that redefines a field the way `current` does proves nothing.
 */
function genuineBases(
   current: SourceDef,
   modelDef: ModelDef,
   seen: ReadonlySet<SourceDef>,
): SourceDef[] {
   const out: SourceDef[] = [];
   const add = (s: unknown) => {
      const def = s as SourceDef | undefined;
      if (def && isSourceDef(def) && !seen.has(def) && !out.includes(def)) {
         out.push(def);
      }
   };
   const declared = resolveDeclaredSource(current, modelDef);
   if (declared.kind === "resolved") add(declared.source);
   if (declared.kind === "unresolvable") return out;
   add(resolveExtendedSource(current, modelDef));
   add(resolveQuerySourceBase(current, modelDef));
   add(inferredExtendedSource(current, modelDef));
   if (!(current as { sourceID?: unknown }).sourceID && current.location) {
      sourcesAtLocationOf(current, modelDef).forEach(add);
   }
   return out;
}

/**
 * The other sources `modelDef` holds at `current`'s location. For an inline
 * `X extend {...}`, which has no sourceID and keeps X's location, these are
 * X and its copies. Each caller decides whether `current` is one, and which
 * of these it can use: {@link genuineBases} takes each as a base;
 * {@link inlineExtendChildAnchor} takes only one with its own sourceID,
 * which it can prove in that declaration's compile.
 */
function sourcesAtLocationOf(
   current: SourceDef,
   modelDef: ModelDef,
): SourceDef[] {
   return Object.values(modelDef.contents).filter(
      (value): value is SourceDef =>
         isSourceDef(value) &&
         value !== current &&
         sameLocation(value.location, current.location),
   );
}

/**
 * Whether `candidate`, from the SAME compile as `condition`, holds it: the
 * same object (Malloy never mutates a `FilterCondition`, so identity survives
 * each copy), or one with the same code written at the same position (a file
 * imported along two paths is compiled twice, and a query-shaped source
 * copies its conditions). Positions are only ever compared within one
 * compile, where every copy of a file has the same text.
 */
function holdsCondition(
   candidate: SourceDef | undefined,
   condition: FilterCondition,
): boolean {
   if (!candidate) return false;
   return (
      !!candidate.filterList?.includes(condition) ||
      siblingCandidateOwnsCondition(candidate, condition)
   );
}

/** What {@link findFilterOrigin} found. */
interface FilterOrigin {
   origin: SourceDef;
   /** `origin` is the base an inline `where:` was written on. */
   inlineBase: boolean;
   /**
    * A declaration in this compile that holds the condition but did not
    * write it: `struct` is compared against `origin` here, and `prove`'s own
    * copy of the condition is then proven in the compile of the file that
    * declares `prove` ({@link assertProvenInOwnCompile}).
    */
   prove?: SourceDef;
}

/**
 * The farthest ancestor of `struct` in this compile that holds `condition`
 * ({@link holdsCondition}), along {@link genuineBases}, then
 * {@link findConditionOriginByLocation} for the declaration that wrote it.
 *
 * `struct`'s own twin ({@link isSameDeclaration}) and a non-composite
 * `unresolved` (`struct` before its joined composites were resolved) are walked
 * through but never returned: they carry the same joins as `struct`, so
 * comparing against them proves nothing.
 *
 * An ancestor whose declaration does not contain the condition only
 * inherited it, from a file this compile does not import (Malloy imports are
 * not transitive), so it comes back as `prove` too: compared against it alone,
 * a redefinition it shares with `struct` would prove nothing. For a resolved
 * composite member with no such ancestor, the composite's own derivation is
 * walked.
 *
 * `trusted` says this compile's file positions match its sibling compiles'
 * (it is one of them), so a position found here may be looked up in a
 * sibling compile. The executed compile may be a served copy, which shifts
 * positions, so the first call is never trusted.
 *
 * Returns `struct` itself when nothing resolves; the caller treats that as
 * "cannot prove", not "nothing to check".
 */
function findFilterOrigin(
   struct: SourceDef,
   condition: FilterCondition,
   modelDef: ModelDef | undefined,
   resolveSibling?: SiblingModelDefResolver,
   unresolved?: SourceDef,
   virtualUrl?: string,
   trusted = false,
): FilterOrigin {
   let origin = struct;
   let current = struct;
   let twin: SourceDef | undefined;
   let ancestorUnresolved = false;
   const seen = new Set<SourceDef>([struct]);
   const at = firstFieldUsageLocation(condition);
   for (let depth = 0; depth < ANCESTOR_WALK_MAX_DEPTH; depth++) {
      const bases = modelDef ? genuineBases(current, modelDef, seen) : [];
      let next: SourceDef | undefined =
         bases.find((b) => holdsCondition(b, condition)) ?? bases[0];
      // The declaration that wrote the condition, by the span of its text.
      if (modelDef && !holdsCondition(next, condition)) {
         const candidate = at && findConditionOriginByLocation(modelDef, at);
         if (candidate && !seen.has(candidate)) {
            next ??= candidate;
            if (holdsCondition(candidate, condition)) next = candidate;
         }
      }
      if (!next || !holdsCondition(next, condition)) {
         ancestorUnresolved = !next;
         break;
      }
      if (
         !isSameDeclaration(next, struct) &&
         (!unresolved ||
            !isSameDeclaration(next, unresolved) ||
            isComposite(unresolved))
      ) {
         origin = next;
      } else {
         twin ??= next;
      }
      seen.add(next);
      current = next;
   }
   if (origin !== struct) {
      return declares(origin, at, modelDef)
         ? { origin, inlineBase: false }
         : { origin, inlineBase: false, prove: origin };
   }
   const fallback = findOriginWithoutAncestor(struct, condition, modelDef, {
      resolveSibling,
      unresolved,
      virtualUrl,
      trusted,
      twin,
      ancestorUnresolved,
   });
   if (fallback.origin !== struct || !isComposite(unresolved)) return fallback;
   // A resolved composite member's filter comes from the composite Malloy
   // resolved it from, so the composite's own derivation is walked too.
   const composite = unresolved!;
   const viaComposite = findFilterOrigin(
      composite,
      condition,
      modelDef,
      resolveSibling,
      undefined,
      virtualUrl,
      trusted,
   );
   if (viaComposite.origin !== composite) return viaComposite;
   if (!holdsCondition(composite, condition)) return fallback;
   if (declares(composite, at, modelDef))
      return { origin: composite, inlineBase: false };
   return declarationOf(composite, modelDef)
      ? { origin: composite, inlineBase: false, prove: composite }
      : fallback;
}

/**
 * Whether `struct`'s own declaration contains the text at `at`. An inline
 * `X extend {...}` (no sourceID) keeps X's location and may read what is
 * written after X, so for one the compile must hold the whole file, whose
 * other statements then tell X's text from the extend's.
 */
function declares(
   struct: SourceDef,
   at: DocumentLocationLike | undefined,
   modelDef: ModelDef | undefined,
): boolean {
   const location = locationOf(struct);
   if (!at || !location || !writtenIn(location, at, modelDef)) return false;
   return (
      typeof struct.sourceID === "string" ||
      (!!modelDef && isThisCompilesFile(at.url, modelDef))
   );
}

/** {@link findFilterOrigin} once no ancestor in this compile holds the condition. */
function findOriginWithoutAncestor(
   struct: SourceDef,
   condition: FilterCondition,
   modelDef: ModelDef | undefined,
   walk: {
      resolveSibling?: SiblingModelDefResolver;
      unresolved?: SourceDef;
      virtualUrl?: string;
      trusted: boolean;
      twin?: SourceDef;
      ancestorUnresolved: boolean;
   },
): FilterOrigin {
   const { resolveSibling, unresolved, virtualUrl, trusted, twin } = walk;
   const at = firstFieldUsageLocation(condition);
   // An inline `X extend { where: }` keeps X's location; `source: a is X` gets its own. Same-location aliases are one declaration, so the first stands in.
   const sameLocationBase = (
      contents: ModelDef["contents"],
      lacksCondition: (v: SourceDef) => boolean,
   ) =>
      Object.values(contents).find(
         (v): v is SourceDef =>
            isSourceDef(v) &&
            sameLocation(v.location, struct.location) &&
            lacksCondition(v),
      );
   const inlineBase =
      sameLocationBase(
         modelDef?.contents ?? {},
         // This is what makes it "X without the new where:".
         (v) => v !== struct && !holdsCondition(v, condition),
      ) ??
      // A selective import leaves X out of this compile; its own file's compile has it, found by position, so only from a compile whose positions match it. A resolved composite member's filter was grafted from the composite, not written on the member.
      // Never `struct`'s own declaration from that compile: an inline `X extend` has no sourceID, and a declared source sharing `struct`'s is its twin, not its base.
      (trusted
         ? sameLocationBase(
              (!isComposite(unresolved) &&
                 struct.location &&
                 resolveSibling?.(canonicalUrl(struct.location.url))
                    ?.contents) ||
                 {},
              (v) =>
                 !sharesSourceID(v, struct) &&
                 !siblingCandidateOwnsCondition(v, condition),
           )
         : undefined);
   // Ahead of the sibling-owner leg, which would settle for the struct's own twin in the sibling compile.
   if (inlineBase) return { origin: inlineBase, inlineBase: true };
   // The executed compile's own declaration of the condition, when it
   // compiled the condition's file, ahead of another compile's: a served
   // copy compiles an importing file over its re-rooted base, whose stored
   // column may be a redefinition (a native big-integer read), so the
   // author's compile of the same file binds the name to a different field
   // (P2-22). When that declaration is `struct` itself, the condition is
   // its own `where:`, compiled against its own fields, and is checked as
   // fresh. Another struct there (the declaration a caller's inline
   // `extend` derives from) is the origin, so a rebinding is still denied.
   const local =
      modelDef && at ? findConditionOriginByLocation(modelDef, at) : undefined;
   if (local && siblingCandidateOwnsCondition(local, condition)) {
      return { origin: local, inlineBase: false };
   }
   if (trusted) {
      const sibling = findSiblingDeclaringSource(at, resolveSibling);
      if (sibling && siblingCandidateOwnsCondition(sibling, condition)) {
         return { origin: sibling, inlineBase: false };
      }
   }
   // A twin is only a same-named struct, not the declaration, so it stands in only where no sibling compile can exist: a model with no resolver, or the /compile text compiled for this request alone.
   const inVirtualFile =
      !!at && !!virtualUrl && canonicalUrl(at.url) === canonicalUrl(virtualUrl);
   if (twin && walk.ancestorUnresolved && (!resolveSibling || inVirtualFile)) {
      return { origin: twin, inlineBase: false };
   }
   return { origin: struct, inlineBase: false };
}

/** Whether two structs carry one declared sourceID (an inline `extend` has none). */
function sharesSourceID(a: SourceDef, b: SourceDef): boolean {
   const id = (s: SourceDef) => (s as { sourceID?: unknown }).sourceID;
   return typeof id(a) === "string" && id(a) === id(b);
}

/**
 * Whether a sibling-compile `candidate` actually WROTE `condition` (same
 * `code` and field-usage position), not merely contains its position: an
 * outer struct's span can wrap an inline join member's `where:` that belongs
 * to the member. The cross-compile form of `filterList.includes(condition)`.
 */
function siblingCandidateOwnsCondition(
   candidate: SourceDef,
   condition: FilterCondition,
): boolean {
   const at = firstFieldUsageLocation(condition);
   if (!at) return false;
   return !!candidate.filterList?.some((c) => {
      if (c.code !== condition.code) return false;
      const candidateAt = firstFieldUsageLocation(c);
      return !!candidateAt && samePosition(candidateAt, at);
   });
}

/** Whether `condition` reads no field (e.g. `where: true`): nothing could
 *  have moved, so it is safe whether or not its origin resolves. An empty
 *  top-level `fieldUsage` implies an empty closure. */
function conditionReadsNoField(condition: FilterCondition): boolean {
   const refSummary = (condition as { refSummary?: RefSummaryLike }).refSummary;
   return !refSummary?.fieldUsage || refSummary.fieldUsage.length === 0;
}

/**
 * POSITIVE signals that a condition is fresh (see {@link isOwnFreshFilter}).
 * `queryLocation` (`prepared._query.location`, set for every run) covers a
 * named query's inline extend, which may carry its base's `.location`.
 * `callerText` is where the caller's own request text sits (never a cell's or
 * a named run's, which are the author's); `virtualUrl` is the `/compile` check
 * file that re-translates the author's own model text for this one request, so
 * no sibling compile exists for what it holds.
 */
interface FreshnessContext {
   callerText?: { url: string; fromLine: number };
   queryLocation?: DocumentLocationLike;
   // The span of the query that built a query source's base; set only on that base's descent.
   enclosing?: DocumentLocationLike;
   virtualUrl?: string;
   // `/compile` append: the saved model, whose text opens `virtualUrl`'s
   // unchanged, up to `callerText.fromLine`.
   savedUrl?: string;
}

/**
 * Whether `condition` is PROVEN to be `struct`'s own fresh filter, by its
 * parse location lying in `struct`'s span or `queryLocation`. Also fresh when
 * `enclosing` holds both the condition and `struct`'s own location: an
 * anonymous query-source base (`duckdb.sql(...)`) shares no location with a
 * named source, so only the query's span proves its inline `where:` fresh; a
 * named base keeps its declaration's location, outside the span, and stays
 * refused. Being unrecognized is not proof: an inherited condition from a
 * narrower compile is unrecognized too. `struct`'s own span proves nothing
 * unless `spanProves`: an inline `X extend` keeps X's location, so X's own
 * `where:` lies in its span, and only a compile that can find X (or a declared
 * `struct`) may read it as fresh.
 */
function isOwnFreshFilter(
   struct: SourceDef,
   condition: FilterCondition,
   freshness: FreshnessContext,
   modelDef: ModelDef | undefined,
   spanProves = true,
): boolean {
   const at = firstFieldUsageLocation(condition);
   if (!at) return false;
   if (spanProves && declares(struct, at, modelDef)) return true;
   const structLocation = locationOf(struct);
   const { enclosing, queryLocation } = freshness;
   if (
      enclosing &&
      structLocation &&
      writtenIn(enclosing, at, modelDef) &&
      writtenIn(enclosing, structLocation, modelDef)
   ) {
      return true;
   }
   return !!queryLocation && writtenIn(queryLocation, at, modelDef);
}

/** Whether the caller wrote `condition` itself, which is not a row-security control. */
function isCallerWritten(
   condition: FilterCondition,
   callerText: FreshnessContext["callerText"],
): boolean {
   const at = firstFieldUsageLocation(condition);
   return (
      !!at &&
      !!callerText &&
      canonicalUrl(at.url) === canonicalUrl(callerText.url) &&
      at.range.start.line >= callerText.fromLine
   );
}

/** One step from a declaration to a struct it holds: its query base, or a join by name. */
type AnchorHop = { kind: "base" } | { kind: "join"; name: string };

/**
 * Where a struct sits in a declaration this compile holds: the declaration,
 * and the hops from it to the struct. Lets a condition on the struct be
 * proven in the declaration's own compile, by its sourceID and the same
 * hops, never by a position or an object shared across compiles.
 */
interface Anchor {
   declaration: SourceDef;
   hops: readonly AnchorHop[];
   /**
    * The struct is from a generated copy of the declaration's file, which has no
    * compile of its own: it is compared with the declaration's, never taken as equal.
    */
   copied?: boolean;
}

/**
 * The declaration `struct` (for a resolved composite member, the composite it
 * was resolved from) is an unmodified copy of, among this compile's own
 * declarations (`contents` or the source registry): itself, or its twin
 * ({@link isSameDeclaration}). Undefined for anything a request or a
 * derivation modified.
 */
function declarationOf(
   struct: SourceDef,
   modelDef: ModelDef | undefined,
): SourceDef | undefined {
   if (!modelDef || typeof struct.sourceID !== "string") return undefined;
   const declared = [
      ...Object.values(modelDef.contents),
      ...Object.values(modelDef.sourceRegistry ?? {}).map((v) => v.entry),
   ];
   for (const value of declared) {
      if (
         value &&
         isSourceDef(value as SourceDef) &&
         (value === struct || isSameDeclaration(value as SourceDef, struct))
      ) {
         return value as SourceDef;
      }
   }
   return undefined;
}

/** `struct`'s anchor: its own declaration, else the one `parent` reached it by. */
function anchorOf(
   struct: SourceDef,
   unresolved: SourceDef | undefined,
   modelDef: ModelDef | undefined,
   parent: Anchor | undefined,
   resolveSibling: SiblingModelDefResolver | undefined,
): Anchor | undefined {
   const at = isComposite(unresolved) ? unresolved! : struct;
   const author = authorsDeclarationOf(at, resolveSibling);
   if (author) return { declaration: author, hops: [], copied: true };
   const declaration = declarationOf(at, modelDef);
   return declaration ? { declaration, hops: [] } : parent;
}

/**
 * The declaration that `struct`, of a generated copy of an author's file
 * ({@link rewrittenFileOf}), is a copy of: the one of its name in the compile of that
 * file. Undefined for any other struct, and where the file is not found.
 */
function authorsDeclarationOf(
   struct: SourceDef,
   resolveSibling: SiblingModelDefResolver | undefined,
): SourceDef | undefined {
   const copy = parseSourceID(struct.sourceID);
   const url = copy && rewrittenFileOf(copy.url);
   if (!url) return undefined;
   const own = resolveSibling?.(canonicalUrl(url))?.contents[copy.name];
   if (!own || !isSourceDef(own)) return undefined;
   const declared = parseSourceID(own.sourceID);
   return declared?.name === copy.name &&
      canonicalUrl(declared.url) === canonicalUrl(url)
      ? own
      : undefined;
}

/**
 * Assert every INHERITED entry in `struct.filterList` (an inherited `where:`
 * or a grafted condition) still binds as where it was declared, then recurse
 * into every joined source, a query source's base, and every join a query
 * stage (`pipeline`, or a query source's own) adds. Only a condition that
 * reads no field or is proven fresh is skipped; an unresolvable origin
 * DENIES, since a caller-modified struct could otherwise exploit "can't tell"
 * reading as "fine". Runs for every executed struct, gated or not: a plain
 * filtered source is just as misbindable.
 *
 * `visited` ends a cycle silently (already checked). Exhausting `depth`
 * THROWS: a struct beyond the bound was never checked.
 */
export function assertInheritedSourceFiltersBind(
   struct: SourceDef,
   modelDef: ModelDef | undefined,
   freshness: FreshnessContext = {},
   resolveSibling: SiblingModelDefResolver | undefined = undefined,
   depth = 0,
   visited: Set<SourceDef> = new Set(),
   alreadyProven: ReadonlySet<FilterCondition> = new Set(),
   // `struct` before composite resolution, from the same compile.
   unresolved: SourceDef | undefined = undefined,
   // The run query's own stages, whose `extend:` joins hang off no struct.
   pipeline: readonly StageLike[] | undefined = undefined,
   // Where the struct that holds `struct` sits in a declaration.
   parent: Anchor | undefined = undefined,
   // This query's own-compile proofs, shared by every struct it walks.
   memo: OwnCompileProofs = new Map(),
): void {
   if (visited.has(struct)) return;
   if (depth > MAX_JOIN_RECURSION_DEPTH) {
      throw new Error(
         "row-security filter recursion exceeded the join-depth resolution bound",
      );
   }
   visited.add(struct);
   const anchor = anchorOf(
      struct,
      unresolved,
      modelDef,
      parent,
      resolveSibling,
   );
   for (const condition of struct.filterList ?? []) {
      // A grafted condition's location is where the graft compiled it, so
      // this walk cannot classify it; the caller already proved it
      // (`assertGraftedGateBindsToDeclaringSource`).
      if (alreadyProven.has(condition)) continue;
      if (conditionReadsNoField(condition)) continue;
      if (isCallerWritten(condition, freshness.callerText)) continue;
      assertInheritedConditionBinds(struct, condition, {
         modelDef,
         freshness,
         resolveSibling,
         unresolved,
         trusted: false,
         proving: new Set(),
         anchor,
         memo,
      });
   }
   const descend = (
      next: SourceDef,
      hop: AnchorHop | undefined,
      nextUnresolved?: SourceDef,
      enclosing?: DocumentLocationLike,
   ) =>
      assertInheritedSourceFiltersBind(
         next,
         modelDef,
         { ...freshness, enclosing },
         resolveSibling,
         depth + 1,
         visited,
         alreadyProven,
         nextUnresolved,
         undefined,
         anchor && hop
            ? { ...anchor, hops: [...anchor.hops, hop] }
            : hop && inlineExtendChildAnchor(struct, next, hop, modelDef),
         memo,
      );
   // No `fields` means not a real compiled struct (e.g. a test double):
   // nothing to walk, and the filter check above already denies as needed.
   for (const field of struct.fields ?? []) {
      if (isJoined(field) && isSourceDef(field)) {
         const unresolvedJoin = unresolved?.fields?.find(
            (f) => isJoined(f) && activeName(f) === activeName(field),
         );
         descend(
            field as unknown as SourceDef,
            { kind: "join", name: activeName(field) },
            unresolvedJoin as unknown as SourceDef | undefined,
         );
      }
   }
   // A query source's rows come from its base and stages, none of which are in `fields`.
   if ((struct as { type?: string }).type === "query_source") {
      const base = resolveQuerySourceBase(struct, modelDef);
      if (!base) {
         throw new Error("a query source's base could not be resolved");
      }
      const resolvedBase = resolveCompositeResolvedBase(struct);
      const own = queryOf(struct);
      // `query.location` survives the alias/extend/join re-stamping of `struct.location`.
      descend(
         resolvedBase ?? base,
         { kind: "base" },
         resolvedBase ? base : undefined,
         own?.location,
      );
      stageJoins(own?.pipeline).forEach((join) => descend(join, undefined));
   }
   stageJoins(pipeline).forEach((join) => descend(join, undefined));
}

/**
 * The anchor of `next`, `struct`'s child at `hop`, when `struct` has none of
 * its own because it is a request's inline `X extend {...}` (no sourceID, X's
 * location) and `next` is X's own child there, unmodified: the same object,
 * or the same declaration ({@link isSameDeclaration}), the bar
 * {@link declarationOf} holds a declaration to. A join or base the extend
 * changed matches nothing and stays unanchored, so it is denied as before.
 */
function inlineExtendChildAnchor(
   struct: SourceDef,
   next: SourceDef,
   hop: AnchorHop,
   modelDef: ModelDef | undefined,
): Anchor | undefined {
   if (!modelDef || typeof struct.sourceID === "string" || !struct.location) {
      return undefined;
   }
   for (const declaration of sourcesAtLocationOf(struct, modelDef)) {
      // An anchor is proven in its declaration's own compile, found by its
      // sourceID; a source with none cannot be.
      if (typeof declaration.sourceID !== "string") continue;
      const theirs = followHops(declaration, [hop], modelDef)?.struct;
      if (theirs && (theirs === next || isSameDeclaration(theirs, next))) {
         return { declaration, hops: [hop] };
      }
   }
   return undefined;
}

/** A query source's own query: where it was written, and its stages. */
function queryOf(struct: SourceDef):
   | {
        location?: DocumentLocationLike;
        pipeline?: readonly StageLike[];
     }
   | undefined {
   return (
      struct as {
         query?: {
            location?: DocumentLocationLike;
            pipeline?: readonly StageLike[];
         };
      }
   ).query;
}

/** How one inherited condition is proven ({@link assertInheritedConditionBinds}). */
interface ConditionProof {
   modelDef: ModelDef | undefined;
   freshness: FreshnessContext;
   resolveSibling: SiblingModelDefResolver | undefined;
   // `struct` before composite resolution, from the same compile.
   unresolved: SourceDef | undefined;
   // See `findFilterOrigin`.
   trusted: boolean;
   // The declarations being proven in their own compiles, by sourceID.
   proving: ReadonlySet<string>;
   // Where `struct` sits in a declaration this compile holds.
   anchor: Anchor | undefined;
   // This query's own-compile proofs, by declaration, hops and code.
   memo: OwnCompileProofs;
}

/**
 * Each own-compile proof one query has made ({@link assertProvenInOwnCompile}),
 * keyed by the declaration's sourceID, the hops and the condition's code:
 * `true` for a proof that held, else the error it failed with, so a failure
 * stays a denial. Without it a deep chain under many joins repeats the same
 * proof once per join.
 */
type OwnCompileProofs = Map<string, true | { failure: unknown }>;

let ownCompileProofsMade = 0;
/** How many own-compile proofs this process has made, not counting memo hits. For tests. */
export function ownCompileProofCount(): number {
   return ownCompileProofsMade;
}

/**
 * Assert that one inherited `condition` on `struct` reads, on `struct`, the
 * fields it read where it was written. THROWS an
 * {@link InheritedFilterUnverifiedError} when it does not, or cannot be shown.
 *
 * Where this compile holds no declaration that wrote it, the proof continues
 * in a declaration's own compile ({@link assertProvenInOwnCompile}): the
 * ancestor `struct` was compared against, or else `struct`'s own anchor.
 */
function assertInheritedConditionBinds(
   struct: SourceDef,
   condition: FilterCondition,
   proof: ConditionProof,
): void {
   const { unresolved, anchor } = proof;
   let declaring: SourceDef | undefined;
   try {
      // Before the fresh-filter check: an inline `extend {}` may carry its
      // base's `.location`, which would wrongly "prove" an inherited
      // condition fresh.
      const { origin, inlineBase, prove } = findFilterOrigin(
         struct,
         condition,
         proof.modelDef,
         proof.resolveSibling,
         unresolved,
         proof.freshness.virtualUrl,
         proof.trusted,
      );
      declaring = origin;
      if (origin !== struct) {
         assertFilterConditionBindsToDeclaringSource(
            origin,
            struct,
            condition,
            unresolved,
            inlineBase,
         );
         if (!prove) return;
         // An ancestor that only inherited the condition: proven in its own
         // compile when it is a declaration, else through `struct`'s anchor,
         // else through another holder here (a declaration in the request
         // text has no compile of its own).
         const target = anchorOf(
            prove,
            undefined,
            proof.modelDef,
            anchor,
            proof.resolveSibling,
         );
         if (!(target && ownCompileOf(target, proof))) {
            if (proveThroughHolder(struct, condition, proof)) return;
         }
         assertProvenInOwnCompile(struct, target, condition, proof);
         return;
      }
      // An inline `X extend` keeps X's location, so its span proves nothing
      // fresh when X is not in this compile. A trusted compile finds X in
      // X's own file's compile (`findFilterOrigin`); this one may not look
      // there, so the anchor is proven first.
      const declared = typeof struct.sourceID === "string";
      if (
         !declared &&
         !proof.trusted &&
         anchor &&
         ownCompileOf(anchor, proof)
      ) {
         assertProvenInOwnCompile(struct, anchor, condition, proof);
         return;
      }
      if (
         isOwnFreshFilter(
            struct,
            condition,
            proof.freshness,
            proof.modelDef,
            declared || proof.trusted,
         )
      ) {
         return;
      }
      const composite = isComposite(unresolved) ? unresolved : undefined;
      const members = composite
         ? membersDeclaringCondition(composite, condition)
         : [];
      if (members.length > 0) {
         for (const member of members) {
            declaring = member;
            assertFilterConditionBindsToDeclaringSource(
               member,
               struct,
               condition,
            );
         }
         return;
      }
      if (anchor && ownCompileOf(anchor, proof)) {
         assertProvenInOwnCompile(struct, anchor, condition, proof);
         return;
      }
      if (proveThroughHolder(struct, condition, proof)) return;
      if (anchor && proof.resolveSibling) {
         assertProvenInOwnCompile(struct, anchor, condition, proof);
         return;
      }
      declaring = undefined;
      throw new Error(
         "a row-security filter's declaring source could not be resolved",
      );
   } catch (err) {
      if (err instanceof InheritedFilterUnverifiedError) throw err;
      throw InheritedFilterUnverifiedError.of(err, condition, declaring);
   }
}

/**
 * The last resort for a struct with no base this compile can name and no
 * compile of its own to be proven in, such as a source declared in the
 * request text over a table-backed source (whose base the inferred-base
 * reader cannot order against an import): any declaration in this compile
 * that holds the condition is a candidate. `struct` is compared against it
 * here and, unless it wrote the condition, it is proven in its own compile,
 * so each attempt is a whole proof and the first that succeeds suffices; a
 * neighbour that holds the condition but redefines a field it reads fails its
 * own proof. True when one succeeds; THROWS the first failure when every
 * candidate fails; false when there is none.
 */
function proveThroughHolder(
   struct: SourceDef,
   condition: FilterCondition,
   proof: ConditionProof,
): boolean {
   const { modelDef, unresolved } = proof;
   if (!modelDef) return false;
   const at = firstFieldUsageLocation(condition);
   const candidates = new Set<SourceDef>();
   for (const value of [
      ...Object.values(modelDef.contents),
      ...Object.values(modelDef.sourceRegistry ?? {}).map((v) => v.entry),
   ]) {
      const def = value as SourceDef | undefined;
      if (
         def &&
         isSourceDef(def) &&
         def !== struct &&
         !isSameDeclaration(def, struct) &&
         !(unresolved && isSameDeclaration(def, unresolved)) &&
         holdsCondition(def, condition)
      ) {
         candidates.add(def);
      }
   }
   // The writer first: it needs no further proof.
   const ordered = [...candidates].sort(
      (a, b) =>
         Number(declares(b, at, modelDef)) - Number(declares(a, at, modelDef)),
   );
   let firstFailure: unknown;
   for (const holder of ordered) {
      try {
         assertFilterConditionBindsToDeclaringSource(
            holder,
            struct,
            condition,
            unresolved,
         );
         if (!declares(holder, at, modelDef)) {
            assertProvenInOwnCompile(
               holder,
               { declaration: holder, hops: [] },
               condition,
               proof,
            );
         }
         return true;
      } catch (err) {
         firstFailure ??= err;
      }
   }
   if (firstFailure !== undefined) throw firstFailure;
   return false;
}

/**
 * Prove the copies of `condition` held at `anchor` in the compile of the file
 * that declares `anchor.declaration`, which imports that file's bases: the
 * walk there reaches further back than this compile's did. Whatever `struct`
 * was compared against was compared here, so the two proofs chain without
 * comparing a field, a position or an object across compiles: the
 * declaration is found there by its sourceID (`name@url`), the struct by the
 * same hops, and its copies of the condition by code. That compile is one of
 * the package's own, so its positions match its siblings' and the proof there
 * is `trusted`. Only a `struct` of a generated copy of the file is compared with
 * the one found there, by the fields the condition reads. THROWS when the
 * compile, the declaration, the struct or a copy of the condition cannot be
 * found, on a cycle, or past the walk bound.
 */
function assertProvenInOwnCompile(
   struct: SourceDef,
   anchor: Anchor | undefined,
   condition: FilterCondition,
   proof: ConditionProof,
): void {
   const found = anchor && ownCompileOf(anchor, proof);
   if (!found && anchor && ownCompileBoundHit(anchor, proof)) {
      throw new Error(
         "a row-security filter's own-compile proof reached a cycle or the resolution bound",
      );
   }
   const { compile, own, sourceID } = found ?? {};
   const held =
      own && anchor ? followHops(own, anchor.hops, compile) : undefined;
   const copies = (held?.struct.filterList ?? []).filter(
      (c) => c.code === condition.code,
   );
   if (!own || !held || copies.length === 0 || typeof sourceID !== "string") {
      throw new Error(
         "a row-security filter's declaring source could not be resolved",
      );
   }
   if (anchor!.copied) {
      for (const copy of copies) {
         assertFilterConditionBindsToDeclaringSource(
            held.struct,
            struct,
            copy,
            proof.unresolved,
         );
      }
   }
   const key = JSON.stringify([sourceID, anchor!.hops, condition.code]);
   const seen = proof.memo.get(key);
   if (seen === true) return;
   if (seen) throw seen.failure;
   ownCompileProofsMade++;
   try {
      for (const copy of copies) {
         if (conditionReadsNoField(copy)) continue;
         assertInheritedConditionBinds(held.struct, copy, {
            modelDef: compile,
            freshness: { enclosing: held.enclosing },
            resolveSibling: proof.resolveSibling,
            unresolved: held.unresolved,
            trusted: true,
            proving: new Set([...proof.proving, sourceID]),
            anchor: { declaration: own, hops: anchor!.hops },
            memo: proof.memo,
         });
      }
   } catch (failure) {
      proof.memo.set(key, { failure });
      throw failure;
   }
   proof.memo.set(key, true);
}

/** Whether proving `anchor` in its own compile would close a cycle or pass the walk bound. */
function ownCompileBoundHit(anchor: Anchor, proof: ConditionProof): boolean {
   const sourceID = anchor.declaration.sourceID;
   return (
      typeof sourceID === "string" &&
      (proof.proving.has(sourceID) ||
         proof.proving.size >= MAX_OWN_COMPILE_PROOFS)
   );
}

/** `anchor`'s declaration in its own file's compile, by sourceID; undefined on a cycle or past the walk bound. */
function ownCompileOf(
   anchor: Anchor,
   proof: ConditionProof,
): { compile: ModelDef; own: SourceDef; sourceID: string } | undefined {
   const saved = savedDeclarationOf(anchor.declaration, proof.freshness);
   const sourceID = saved ? saved.sourceID : anchor.declaration.sourceID;
   const url = saved ? saved.url : anchor.declaration.location?.url;
   if (typeof sourceID !== "string" || !url) return undefined;
   if (proof.proving.has(sourceID)) return undefined;
   if (proof.proving.size >= MAX_OWN_COMPILE_PROOFS) return undefined;
   const compile = proof.resolveSibling?.(canonicalUrl(url));
   const own = Object.values(compile?.contents ?? {}).find(
      (v): v is SourceDef =>
         isSourceDef(v) &&
         v.sourceID === sourceID &&
         (!saved ||
            JSON.stringify(v.location?.range.start) ===
               JSON.stringify(anchor.declaration.location?.range.start)),
   );
   return compile && own ? { compile, own, sourceID } : undefined;
}

/**
 * A declaration of `/compile` append's virtual file, addressed in the saved
 * model it was copied from: that file opens the virtual one unchanged, so a
 * declaration that starts before the caller's text is the saved model's
 * (`/compile` refuses text that continues one), at the same position, under its name and the saved file's URL. Undefined for
 * anything else, including a declaration in the caller's text.
 */
function savedDeclarationOf(
   declaration: SourceDef,
   freshness: FreshnessContext,
): { url: string; sourceID: string } | undefined {
   const { virtualUrl, savedUrl, callerText } = freshness;
   const { sourceID, location } = declaration as {
      sourceID?: unknown;
      location?: DocumentLocationLike;
   };
   if (!virtualUrl || !savedUrl || !callerText || !location) return undefined;
   if (typeof sourceID !== "string") return undefined;
   if (canonicalUrl(location.url) !== canonicalUrl(virtualUrl))
      return undefined;
   if (location.range.start.line >= callerText.fromLine) return undefined;
   const name = sourceNameIn(sourceID, location.url);
   if (name === undefined) return undefined;
   return { url: savedUrl, sourceID: mkSourceID(name, savedUrl) };
}

/** The struct `hops` reach from `declaration`, as the walk descends to it. */
function followHops(
   declaration: SourceDef,
   hops: readonly AnchorHop[],
   modelDef: ModelDef | undefined,
):
   | {
        struct: SourceDef;
        unresolved?: SourceDef;
        enclosing?: DocumentLocationLike;
     }
   | undefined {
   let current: SourceDef = declaration;
   let unresolved: SourceDef | undefined;
   let enclosing: DocumentLocationLike | undefined;
   for (const hop of hops) {
      if (hop.kind === "base") {
         const base = resolveQuerySourceBase(current, modelDef);
         if (!base) return undefined;
         const resolvedBase = resolveCompositeResolvedBase(current);
         enclosing = queryOf(current)?.location;
         unresolved = resolvedBase ? base : undefined;
         current = resolvedBase ?? base;
      } else {
         const join = current.fields?.find(
            (f) => isJoined(f) && activeName(f) === hop.name,
         );
         if (!join || !isSourceDef(join)) return undefined;
         unresolved = undefined;
         enclosing = undefined;
         current = join as unknown as SourceDef;
      }
   }
   return { struct: current, unresolved, enclosing };
}

/** Duck-typed query stage: only the parts that can carry a join. */
export interface StageLike {
   extendSource?: readonly FieldDef[];
   queryFields?: readonly { type?: string; pipeline?: readonly StageLike[] }[];
}

/** Every source joined by `extend:` in `pipeline`, including inside nests; unlike `collectCallerJoins`' pipeline walk, regardless of who wrote it. */
export function stageJoins(
   pipeline: readonly StageLike[] | undefined,
   depth = 0,
): SourceDef[] {
   if (depth > MAX_JOIN_RECURSION_DEPTH) {
      throw new Error(
         "row-security filter recursion exceeded the join-depth resolution bound",
      );
   }
   const joins: SourceDef[] = [];
   for (const stage of pipeline ?? []) {
      for (const field of stage.extendSource ?? []) {
         if (isJoined(field) && isSourceDef(field)) {
            joins.push(field as unknown as SourceDef);
         }
      }
      for (const field of stage.queryFields ?? []) {
         if (field.type === "turtle") {
            joins.push(...stageJoins(field.pipeline, depth + 1));
         }
      }
   }
   return joins;
}

/** Exported for tests. */
export { fieldPathIdentical, assertProvenInOwnCompile };

// ---------------------------------------------------------------------------
// The bind guard: a re-rooted source still reads what it was written against.
// ---------------------------------------------------------------------------

/**
 * Why a re-rooted source does not keep what its author's source keeps, in
 * the order {@link proveReroot} checks:
 *
 * - `fields`: a field the author's source has is missing from the served
 *   source (one it inherited from a base the re-root replaced), and its
 *   absence is not excused;
 * - `access`: a field is less hidden than the author's of that name (P3), or
 *   a field only the re-root has is public, or less hidden than the author's
 *   field it stores;
 * - `given_terms`: a `where:` term that reads a given (re-applied per caller
 *   at read, never in the table) is not in the served source's own compiled
 *   filters, so the copy would answer every caller with every caller's rows;
 * - `terms_as_written`: a term the re-root leaves to the kept text (a rolling
 *   window over a hidden dimension computed at read) is not in the served
 *   source's compiled filters as the author wrote it;
 * - `filtered_join`: the served compile holds the source only as a join and
 *   the source applies a `where:`, which the governor would prove against its
 *   declaring file's live compile, whose text the re-root changed.
 */
type RerootLoss =
   | "fields"
   | "access"
   | "given_terms"
   | "terms_as_written"
   | "filtered_join";

/** What {@link proveReroot} compares for one re-rooted source. */
export interface RerootProofInput {
   /** The author's compiled source definition. */
   author: unknown;
   /**
    * The served compile's definition of the same declaration: its node, or
    * the joined definition a join holds when the compile has it only as a
    * join. Undefined reads as everything lost.
    */
   served: unknown;
   /** Whether the served compile holds the source as a node with fields of its own. */
   servedHasOwnNode: boolean;
   /**
    * Fields the source may lack, by name: what a left-out join took with it,
    * and the columns the re-root left out of its table.
    */
   excused: ReadonlySet<string>;
   /** The author's text of each term the re-root left to the kept text. */
   termsKeptAsWritten: readonly string[];
   /**
    * The given-reading `where:` terms a compiled source applies, as text and
    * the givens each reads. A throw fails the proof closed.
    */
   givenTerms(def: unknown): { code: string; givens: string[] }[];
}

/**
 * Prove a re-rooted source still reads what its author's source reads: the
 * same fields, each as hidden, and every filter the author's applies at read.
 * Returns the first loss found, or undefined when the re-root keeps them all.
 * Fails closed: an unreadable definition is a loss.
 */
export function proveReroot(input: RerootProofInput): RerootLoss | undefined {
   const authorFields = fieldNamesOf(input.author);
   const servedFields = fieldNamesOf(input.served);
   // A private field the table does not hold (one private on a source this
   // one extends, which the build never selects) cannot be read by the
   // source, its extensions or a caller, so its absence changes no answer.
   const unreadable = privateFieldNamesOf(input.author);
   if (
      [...authorFields].some(
         (name) =>
            !servedFields.has(name) &&
            !input.excused.has(name) &&
            !unreadable.has(name),
      )
   ) {
      return "fields";
   }
   if (!keepsAccess(input.author, input.served)) return "access";
   if (!keepsGivenTerms(input.author, input.served, input.givenTerms)) {
      return "given_terms";
   }
   if (!keepsTermsAsWritten(input.served, input.termsKeptAsWritten)) {
      return "terms_as_written";
   }
   if (!input.servedHasOwnNode && appliesFilters(input.author)) {
      return "filtered_join";
   }
   return undefined;
}

/**
 * Whether the served source applies every given-reading `where:` term the
 * author's applies: the same text, reading the same givens, in its own
 * compiled filters (so a term in a comment, a string or another source never
 * counts). Unreadable or unrecorded terms fail closed.
 */
export function keepsGivenTerms(
   author: unknown,
   served: unknown,
   givenTerms: RerootProofInput["givenTerms"],
): boolean {
   if (!author || !served) return false;
   try {
      const key = (t: { code: string; givens: string[] }) =>
         `${t.code.replace(/\s+/g, " ").trim()}\u0000${t.givens.join(",")}`;
      const kept = new Set(givenTerms(served).map(key));
      return givenTerms(author).every(
         (t) => t.code.trim() !== "" && kept.has(key(t)),
      );
   } catch {
      return false;
   }
}

/**
 * Whether the served source's compiled filters hold each of `codes` (the
 * author's text of a `where:` term), whitespace aside. True for none;
 * unreadable filters fail closed.
 */
export function keepsTermsAsWritten(
   served: unknown,
   codes: readonly string[],
): boolean {
   if (codes.length === 0) return true;
   const filters = (served as { filterList?: unknown } | undefined)?.filterList;
   if (!Array.isArray(filters)) return false;
   const norm = (code: string) => code.replace(/\s+/g, " ").trim();
   const held = new Set(
      (filters as { code?: unknown }[])
         .map((f) => (typeof f?.code === "string" ? norm(f.code) : ""))
         .filter((c) => c !== ""),
   );
   return codes.every((c) => norm(c) !== "" && held.has(norm(c)));
}

/**
 * Whether every field of the served source has the access modifier the
 * author's field of that name has (P3): `public` and none read alike, and a
 * modifier it does not know reads as private, so it never matches a public
 * one. A field only the served copy has (a timeframe column's internal
 * rename, `order_month__stored`; an inlined join's stored column,
 * `carriers__name__stored`) is the re-root's own and must not be public, so a
 * stored column never surfaces under a name the author's source lacks. Nor
 * may it be less hidden than the author's field it is named after (`<field>__…`,
 * the field a timeframe column or an inlined join's column stores): a private
 * field's stored column renamed only `internal` would let a caller's own
 * `extend` read it. Unreadable sources fail closed.
 */
export function keepsAccess(author: unknown, served: unknown): boolean {
   const accessByName = (def: unknown) => {
      const fields = (def as { fields?: unknown } | undefined)?.fields;
      if (!Array.isArray(fields)) return undefined;
      const out = new Map<string, string>();
      for (const f of fields as {
         name?: unknown;
         as?: unknown;
         accessModifier?: unknown;
      }[]) {
         const name = typeof f.as === "string" ? f.as : f.name;
         if (typeof name !== "string") continue;
         out.set(name, hiddenAccess(f) ?? "public");
      }
      return out;
   };
   const before = accessByName(author);
   const after = accessByName(served);
   if (!before || !after) return false;
   const rank = (access: string) =>
      access === "public" ? 0 : access === "internal" ? 1 : 2;
   for (const [name, access] of after) {
      const was = before.get(name);
      if (was !== undefined) {
         if (was !== access) return false;
         continue;
      }
      // The re-root's own: hidden, and at least as hidden as every author
      // field whose stored column it could be.
      let floor = 1;
      for (const [field, fieldAccess] of before) {
         if (name.startsWith(`${field}__`)) {
            floor = Math.max(floor, rank(fieldAccess));
         }
      }
      if (rank(access) < floor) return false;
   }
   return true;
}

/**
 * The `#(carries)` ceiling on a re-rooted compile: per source, the load's
 * classification findings (a `#(carries)` leak, an unclassified field) the
 * served compile has and the compile of record does not. The served compile
 * may reach fields the compile of record never had (a join left out across
 * connections, answered once both sides are built); a source with any such
 * finding is never served from it. A source only the served compile has (a
 * re-rooted base's generated one) is reached only through the author's
 * sources, which are checked, so it is skipped.
 */
export function classificationNotKept(
   record: ReadonlyMap<string, { leaks: string[]; coverage: string[] }>,
   served: ReadonlyMap<string, { leaks: string[]; coverage: string[] }>,
): Map<string, { leaks: string[]; coverage: string[] }> {
   const out = new Map<string, { leaks: string[]; coverage: string[] }>();
   for (const [source, found] of served) {
      const was = record.get(source);
      if (!was) continue;
      const leaks = found.leaks.filter((m) => !was.leaks.includes(m));
      const coverage = found.coverage.filter((m) => !was.coverage.includes(m));
      if (leaks.length === 0 && coverage.length === 0) continue;
      out.set(source, { leaks, coverage });
   }
   return out;
}

/** Whether a source definition applies any `where:` term. */
function appliesFilters(def: unknown): boolean {
   const filters = (def as { filterList?: unknown[] } | undefined)?.filterList;
   return Array.isArray(filters) && filters.length > 0;
}

/** The names of a compiled source's fields (`as`, else `name`). */
function fieldNamesOf(def: unknown): Set<string> {
   const fields = (def as { fields?: { name?: unknown; as?: unknown }[] })
      ?.fields;
   return new Set(
      (fields ?? [])
         .map((f) => (typeof f.as === "string" ? f.as : f.name))
         .filter((n): n is string => typeof n === "string"),
   );
}

/** The names of a compiled source's private fields. */
function privateFieldNamesOf(def: unknown): Set<string> {
   const fields = (
      def as {
         fields?: { name?: unknown; as?: unknown; accessModifier?: unknown }[];
      }
   )?.fields;
   return new Set(
      (fields ?? [])
         .filter((f) => hiddenAccess(f) === "private")
         .map((f) => (typeof f.as === "string" ? f.as : f.name))
         .filter((n): n is string => typeof n === "string"),
   );
}

/** The reason class of one of this module's refusals, read from its message. */
export function inheritedFilterReasonOf(
   message: string,
): InheritedFilterReason {
   if (message.includes("resolves to a different field")) {
      return "redefined_field";
   }
   if (message.includes("inputs are not recorded")) return "unrecorded_join";
   if (message.includes("resolution bound")) return "resolution_bound";
   if (message.includes("could not be resolved")) {
      return "unresolved_declaration";
   }
   // Not one of the guard's refusals (a TypeError, say): still a denial, but
   // not one that tells the author a declaration is missing.
   return "check_failed";
}

/**
 * The guard's refusal of one inherited condition, with what an operator needs
 * to find it: the condition's text and the declaration it was checked
 * against. For the server log only; the caller is told the reason class.
 */
export class InheritedFilterUnverifiedError extends Error {
   constructor(
      message: string,
      readonly reason: InheritedFilterReason,
      readonly filter: {
         text?: string;
         declaringSource?: string;
         declaringFile?: string;
         /** 0-based: the line of {@link declaringFile} the declaration starts on. */
         declaringLine?: number;
      } = {},
   ) {
      super(message);
      this.name = "InheritedFilterUnverifiedError";
   }

   static of(
      err: unknown,
      condition: FilterCondition,
      declaring: SourceDef | undefined,
   ): InheritedFilterUnverifiedError {
      const message = errMessage(err);
      const at = firstFieldUsageLocation(condition);
      const sourceID = (declaring as { sourceID?: unknown } | undefined)
         ?.sourceID;
      const where = declaring?.location ?? at;
      const line = where?.range?.start?.line;
      return new InheritedFilterUnverifiedError(
         message,
         inheritedFilterReasonOf(message),
         {
            ...(typeof condition.code === "string"
               ? { text: condition.code }
               : {}),
            ...(typeof sourceID === "string"
               ? { declaringSource: parseSourceID(sourceID)?.name ?? sourceID }
               : {}),
            ...((declaring?.location?.url ?? at?.url)
               ? { declaringFile: declaring?.location?.url ?? at?.url }
               : {}),
            ...(typeof line === "number" ? { declaringLine: line } : {}),
         },
      );
   }
}
