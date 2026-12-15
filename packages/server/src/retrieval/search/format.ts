// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Box 6, format: box 5's sources, in its order, as the response's cards, in
 * the card shape a listing uses plus the blocks only a ranked answer has.
 * No outside system: the in-memory model only (and, for a value target on a
 * gated source, the query-time lookup with the caller's givens, so the gate
 * decides as it does for a query).
 *
 * - One card per source, in box 5's order. A source's card holds the fields
 *   its own call picked, best first, each naming the targets it answers in
 *   `matched_targets`, as {@link limitPicks} cuts them (a warning counts
 *   what the cut left out). A `source` target
 *   is answered by every served card its own search found, in served
 *   order, each naming it in the card's `matched_targets`; no card is
 *   marked as the answer. A kept source that is no target's result and
 *   holds no field is not served. A field reached
 *   through a join is a field of the source that joins it, with its join
 *   path.
 * - No score and no reason: the order of the cards, and of the fields on a
 *   card, is the ranking. A field served for a target without the ranking
 *   step's check (box 5's `unchecked`) says so in that target's
 *   `matched_targets` entry, with one fixed reason.
 * - Values matched in the value index ride under their dimension as
 *   `values[]`, cut to the ones the call named. For a `dimension` target's
 *   example values, each names the example it matched as its
 *   `search_text`; a picked dimension whose values are not in the index
 *   gets a warning of its own ({@link uncheckedExamplesWarning}), so a page
 *   that drops one field keeps the caveat for the others.
 * - `clusters` has one entry per card: the source to query from, the targets
 *   it answers and its picks. `coverage` (target by entry) is there when
 *   there are two or more entries, and `unresolved_targets` names a target
 *   no card answers.
 *
 * The size limit is the page's (pages.ts): the cards are paged in order, so
 * the last source is the first to move to the next page; a card too large
 * for a page alone loses fields from the end of a target's list first, never
 * a target's first field.
 */

import type { AccessIdentity } from "../../service/access_record";
import type { PackageLookup } from "../../service/environment_ports";
import type { ValueFetcher } from "./values";
import { matchValues } from "./value_match";
import {
   projectEntity,
   summaryViewFor,
   toSourceResults,
   type SourceCard,
} from "./response";
import { fieldPathOf, sourceContextKey } from "../model/package_entities";
import {
   type PackageIndex,
   type ResolvedRequest,
   type ResultEntity,
} from "../model/types";
import type { CatalogNode, CatalogSource } from "../model/catalog";
import type { Target } from "./find";
import type { FcjIndex } from "../index/index_build";
import { PERIOD_TARGET, type Grouped } from "./group";
import type { RankedSource } from "./rerank";
import { keptValues } from "./judge";
import { fieldOf, type Field } from "./fields";

/**
 * How many fields a pick keeps when it is cut to its best field and at most
 * one more: every pick on a card other than the main card. The main card
 * keeps every field its call picked, since a target often needs several
 * fields of the one source the query is written from.
 */
export const FIELDS_PER_PICK_AFTER_FIRST = 2;
/** Most fields one target returns over every source, in served order. */
export const FIELDS_PER_TARGET = 8;

/** What {@link limitPicks} reads of a picked field. */
export interface PickedField {
   /** The source whose card the field is on. */
   sourceKey: string;
   /** Reached through a join from that source (box 4's joined offer, or a joined copy the model holds). */
   joined: boolean;
}

/**
 * The fields box 6 returns, from box 5's picks. Only fields of the card's
 * own source (its own, or reached through its joins) are kept, and a field
 * reached through a join counts like the source's own. Pure.
 *
 * - The main card keeps every pick for a target; every other card keeps its
 *   best pick and at most one more ({@link FIELDS_PER_PICK_AFTER_FIRST}).
 *   The main card is the source a query that answers every target would be
 *   written from: the one with fields on it for the most of the Call's
 *   targets, then the one with the most fields picked, then the earlier in
 *   served order. The ordering call's order is not what decides it, since
 *   that order can change between two runs of one request. The served order
 *   is not changed.
 * - Then each target is cut to {@link FIELDS_PER_TARGET}: the main card's
 *   fields first, then the others' in served order, each in the judge's
 *   order within its source.
 *
 * {@link droppedPicks} lists what the cut left out, for a warning.
 */
export function limitPicks(
   ranked: readonly RankedSource[],
   fieldOf: (key: string) => PickedField | undefined,
): RankedSource[] {
   const mine = (r: RankedSource, keys: readonly string[]) =>
      keys.filter((k) => fieldOf(k)?.sourceKey === r.source);
   const own = (r: RankedSource) =>
      r.picks
         .filter((p) => p.target !== PERIOD_TARGET)
         .map((p) => mine(r, p.keys).length);
   // How many of the Call's targets a source has a field on its own card
   // for, then how many fields in all.
   const weight = ranked.map((r) => {
      const counts = own(r);
      return {
         // A reply may list one target twice: count it once.
         targets: new Set(
            r.picks
               .filter(
                  (p) =>
                     p.target !== PERIOD_TARGET && mine(r, p.keys).length > 0,
               )
               .map((p) => p.target),
         ).size,
         fields: counts.reduce((a, b) => a + b, 0),
      };
   });
   let main = -1;
   weight.forEach((w, i) => {
      const best = main < 0 ? { targets: 0, fields: 0 } : weight[main];
      if (
         w.targets > best.targets ||
         (w.targets === best.targets && w.targets > 0 && w.fields > best.fields)
      )
         main = i;
   });
   const perTarget = new Map<number, number>();
   const limit = (r: RankedSource, i: number): RankedSource => ({
      ...r,
      picks: [...r.picks]
         .sort((a, b) => a.target - b.target)
         .map((p) => {
            const keys = mine(r, p.keys);
            if (p.target === PERIOD_TARGET) {
               return {
                  ...p,
                  keys: keys
                     .filter((k) => !fieldOf(k)?.joined)
                     .slice(0, PERIOD_FIELDS_PER_SOURCE),
               };
            }
            const cut =
               i === main ? keys : keys.slice(0, FIELDS_PER_PICK_AFTER_FIRST);
            const used = perTarget.get(p.target) ?? 0;
            const kept = cut.slice(0, Math.max(0, FIELDS_PER_TARGET - used));
            perTarget.set(p.target, used + kept.length);
            return { ...p, keys: kept };
         }),
   });
   // The main card takes its share of each target's limit first.
   const mainLimited = main >= 0 ? limit(ranked[main], main) : undefined;
   return ranked.map((r, i) => (i === main ? mainLimited! : limit(r, i)));
}

/** One source's fields the model picked for a target and {@link limitPicks} left out. */
export interface DroppedPick {
   source: string;
   target: number;
   keys: string[];
}

/**
 * What {@link limitPicks} left out: each picked field of a card's own source
 * that the response does not carry on that card. A field is listed once per
 * card, under the first target that picked it. A card carries what it kept
 * for a target of the Call, and its period date fields only when it is
 * served at all: when it keeps a field for a target of the Call, or a
 * `source` target found it (`shownAnyway`). A period's date fields are not
 * listed themselves (no target of the Call asked for them), nor a field of
 * another source, which is served on its own card.
 */
export function droppedPicks(
   ranked: readonly RankedSource[],
   limited: readonly RankedSource[],
   fieldOf: (key: string) => PickedField | undefined,
   shownAnyway: ReadonlySet<string> = new Set(),
): DroppedPick[] {
   const out: DroppedPick[] = [];
   ranked.forEach((r, i) => {
      const kept = limited[i]?.picks ?? [];
      const own = kept.filter((q) => q.target !== PERIOD_TARGET);
      const shown =
         shownAnyway.has(r.source) || own.some((q) => q.keys.length > 0);
      const served = new Set((shown ? kept : own).flatMap((q) => q.keys));
      const listed = new Set<string>();
      const byTarget = new Map<number, string[]>();
      for (const p of r.picks) {
         if (p.target === PERIOD_TARGET) continue;
         for (const k of p.keys) {
            if (fieldOf(k)?.sourceKey !== r.source) continue;
            if (served.has(k) || listed.has(k)) continue;
            listed.add(k);
            byTarget.set(p.target, [...(byTarget.get(p.target) ?? []), k]);
         }
      }
      for (const [target, keys] of byTarget)
         out.push({ source: r.source, target, keys });
   });
   return out;
}

/** Most date fields one source returns for a period the question names. */
export const PERIOD_FIELDS_PER_SOURCE = 1;
/** The mark on a date field returned for a period the question names. */
export const PERIOD_FIELD_REASON =
   "A date or time field of this source, returned because the question names a period.";

/** A field path as the value lookup takes it: one name, or its segments. */
function dimensionOf(path: string[]): string | string[] {
   return path.length === 1 ? path[0] : path;
}

/** Distinct values the query-time lookup reads for a gated dimension. */
const GATED_LOOKUP_LIMIT = 2_000;
const GATED_LOOKUP_TIMEOUT_MS = 8_000;

/** Box 6's answer, before paging. */
export interface Formatted {
   /** Every card, in box 5's order. */
   sources: SourceCard[];
   clusters: unknown[];
   coverage?: unknown[];
   unresolved_targets: unknown[];
   warnings: string[];
}

/** The model path a source's card is built under: the request's, else the defining file's. */
function cardModelPath(
   source: CatalogSource,
   request: Pick<ResolvedRequest, "modelPath">,
): string {
   if (request.modelPath && source.modelPaths.includes(request.modelPath)) {
      return request.modelPath;
   }
   return source.modelPaths.includes(source.definedIn)
      ? source.definedIn
      : source.modelPaths[0];
}

function entityAt(node: CatalogNode, modelPath: string) {
   return (
      node.entities.find((e) => e.modelPath === modelPath) ?? node.entities[0]
   );
}

/**
 * The sentence a field reached through a join carries. No article depends
 * on the source's name ("a row of order_items", never "a order_items row").
 */
export function populationNote(home: string, path: string): string {
   return `Reached from ${home} through ${path}, a left join: a row of ${home} with no match keeps a null here, so grouping or counting by it follows ${home}'s rows.`;
}

/**
 * A joined field's description: its own doc, ended as a sentence, then the
 * population note.
 */
export function joinedDescription(
   doc: string | undefined,
   home: string,
   path: string,
): string {
   const note = populationNote(home, path);
   const own = doc?.trim();
   if (!own) return note;
   return `${/[.!?:…]["')\]]*$/.test(own) ? own : `${own}.`} ${note}`;
}

/**
 * A field of another source reached through the card's source's joins, as
 * the card shows it: under its dotted path, with the join path, the join's
 * relationship and the population sentence. Its matched stored values, if
 * any, are added by the caller ({@link matchedValuesFor}).
 */
function joinedRow(
   field: Field,
   source: CatalogSource,
   modelPath: string,
   request: ResolvedRequest,
): ResultEntity {
   const node = field.node;
   return {
      kind: node.kind,
      name: field.name,
      source: source.name,
      environmentName: request.environmentName,
      packageName: request.packageName,
      modelPath,
      doc: joinedDescription(
         node.displayDoc,
         source.name,
         field.joinPath ?? "",
      ),
      ...(node.doc ? { embedDoc: node.doc } : {}),
      ...(node.docSource ? { docSource: node.docSource } : {}),
      ...(node.docInheritedFrom
         ? { docInheritedFrom: node.docInheritedFrom }
         : {}),
      ...(field.joinPath ? { joinPath: field.joinPath } : {}),
      ...(field.relationship ? { relationship: field.relationship } : {}),
      ...(node.dataType ? { dataType: node.dataType } : {}),
      ...(node.code ? { code: node.code } : {}),
   };
}

export interface FormatArgs {
   index: FcjIndex;
   request: ResolvedRequest;
   pkgIndex: PackageIndex;
   targets: readonly Target[];
   /** Box 4's answer: each kept source's hits, for their scores and values. */
   grouped: Grouped;
   /** Box 5's sources, in served order. */
   ranked: readonly RankedSource[];
   environmentStore: PackageLookup;
   /** The gated lookup: valueFetcherFor (the query path) in production, a stand-in in a spec. */
   valueFetcher: ValueFetcher;
   /** Aborted at the request's deadline: no gated lookup starts after it. */
   signal?: AbortSignal;
   /** Who asked, for the access record of each gated value lookup. */
   identity?: AccessIdentity;
}

/** Box 6. */
export async function format(args: FormatArgs): Promise<Formatted> {
   const { index, request, targets, grouped, ranked } = args;
   const warnings: string[] = [];
   const targetOf = new Map(targets.map((t) => [t.index, t]));
   // Each hit's values, by field and target, for the picks that carry them.
   const hitOf = new Map<
      string,
      Map<number, { values?: { value: string; score: number }[] }>
   >();
   for (const g of grouped.sources) {
      for (const [t, offers] of g.offers) {
         for (const o of offers) {
            const byTarget = hitOf.get(o.hit.key) ?? new Map();
            byTarget.set(t, o.hit);
            hitOf.set(o.hit.key, byTarget);
         }
      }
   }
   const rows = new Map<string, ResultEntity>();
   const order: string[] = [];
   const put = (
      key: string,
      row: ResultEntity,
      target: number,
      unchecked = false,
   ) => {
      const prev = rows.get(key);
      if (!prev) {
         row.matchedTargets = [target];
         if (unchecked) row.uncheckedTargets = [target];
         rows.set(key, row);
         order.push(key);
         return;
      }
      prev.matchedTargets ??= [];
      if (!prev.matchedTargets.includes(target))
         prev.matchedTargets.push(target);
      if (unchecked && !prev.uncheckedTargets?.includes(target))
         (prev.uncheckedTargets ??= []).push(target);
      // Another target's matched values for the same field: keep both
      // targets', one per (value, searchText).
      if (row.values?.length) {
         const merged = [...(prev.values ?? [])];
         const seen = new Set(
            merged.map((v) => `${v.value}\u0000${v.searchText}`),
         );
         for (const v of row.values) {
            const k = `${v.value}\u0000${v.searchText}`;
            if (seen.has(k)) continue;
            seen.add(k);
            merged.push(v);
         }
         prev.values = merged;
      }
   };

   const clusters: unknown[] = [];
   const covers: number[][] = [];
   const answered = new Set<number>();
   const picked = (key: string) => {
      const f = fieldOf(index.catalog, key);
      return f && { sourceKey: f.sourceKey, joined: f.joinPath !== undefined };
   };
   const limited = limitPicks(ranked, picked);
   // By target: the picked fields an example value could not be checked
   // against (their values are not in the index).
   const uncheckedExamples = new Map<number, string[]>();
   const noteUnchecked = (
      target: Target | undefined,
      node: CatalogNode,
      label: string,
   ) => {
      if (!target?.exampleValues?.length || node.kind !== "dimension") return;
      const home = index.catalog.sources.get(node.sourceKey);
      if (node.indexed && !home?.gated) return;
      const list = uncheckedExamples.get(target.index) ?? [];
      if (!list.includes(label)) list.push(label);
      uncheckedExamples.set(target.index, list);
   };
   // A source target's results: the kept sources its own search found.
   const sourceHits = sourceTargetHits(index, grouped, targets);
   // Each cut is counted, not named: no warning names a field the response
   // does not carry. Scoping to the source makes it the main card, which
   // keeps up to eight fields a target; a listing of the source has no limit.
   const foundBySourceTarget = new Set(
      [...sourceHits.values()].flatMap((found) => [...found]),
   );
   for (const d of droppedPicks(ranked, limited, picked, foundBySourceTarget)) {
      const target = targetOf.get(d.target);
      const source = index.catalog.sources.get(d.source);
      if (!target || !source) continue;
      const n = d.keys.length;
      const kind =
         target.type === "dimensional_value" ? "dimension" : target.type;
      warnings.push(
         `${n} more field${n === 1 ? "" : "s"} of ${source.name} matched the ${target.type} target ${JSON.stringify(target.text)} and ${n === 1 ? "was" : "were"} left out to keep the response short. To see ${n === 1 ? "it" : "them"}, call get_context again with \`scopes\` set to ${source.name} and that target, or list ${source.name}'s ${kind}s with \`scopes\` set to it and a ${kind} target with no \`search_text\`.`,
      );
   }
   for (const r of limited) {
      const source = index.catalog.sources.get(r.source);
      if (!source) continue;
      const mp = cardModelPath(source, request);
      const picks: Record<number, string[]> = {};
      const joins = new Set<string>();
      const periodKeys: string[] = [];
      // The card answers each source target whose search found this source,
      // with no pick call: the card itself is the result.
      for (const [t, found] of sourceHits) {
         if (!found.has(r.source)) continue;
         put(
            `${r.source}\u0000source\u0000${source.name}`,
            {
               ...projectEntity(
                  entityAt(source.node, mp),
                  request.environmentName,
                  request.packageName,
               ),
               modelPath: mp,
            },
            t,
         );
         picks[t] = [source.node.id];
         answered.add(t);
      }
      for (const pick of r.picks) {
         if (pick.target === PERIOD_TARGET) {
            periodKeys.push(...pick.keys);
            continue;
         }
         const target = targetOf.get(pick.target);
         const unchecked = r.unchecked?.includes(pick.target) ?? false;
         for (const key of pick.keys) {
            const field = fieldOf(index.catalog, key);
            if (!field) continue;
            const node = field.node;
            const hits = hitOf.get(key);
            const hit =
               hits?.get(pick.target) ?? [...(hits?.values() ?? [])][0];
            if (field.joined) {
               const row = joinedRow(field, source, mp, request);
               // The stored values it matched on its own source, cut to the
               // ones the call named, as on that source's card; warned about
               // as on that card too (not indexed), named as this card shows
               // it. A gated home's values are read the way execute_query
               // would read them here: through this card's source and join
               // path, under this card's gate, not the home's (a gate does
               // not follow an author join).
               const home = index.catalog.sources.get(node.sourceKey);
               const matched =
                  hit?.values && keptValues(hit.values, pick.values?.[key]);
               const values = home
                  ? await valuesFor(
                       args,
                       node,
                       home,
                       target,
                       matched,
                       warnings,
                       `${source.name}.${field.name}`,
                       {
                          source,
                          modelPath: mp,
                          path: field.joinPath!.split("."),
                       },
                    )
                  : matchedValuesFor(node, target, matched);
               if (values.length > 0) row.values = values;
               noteUnchecked(target, node, `${source.name}.${field.name}`);
               put(
                  `${field.sourceKey}\u0000${node.kind}\u0000${field.name}`,
                  row,
                  pick.target,
                  unchecked,
               );
            } else {
               const row: ResultEntity = {
                  ...projectEntity(
                     entityAt(node, mp),
                     request.environmentName,
                     request.packageName,
                  ),
                  modelPath: mp,
               };
               const values = await valuesFor(
                  args,
                  node,
                  source,
                  target,
                  hit?.values && keptValues(hit.values, pick.values?.[key]),
                  warnings,
               );
               if (values.length > 0) row.values = values;
               noteUnchecked(target, node, `${node.source}.${node.name}`);
               put(
                  `${node.sourceKey}\u0000${node.kind}\u0000${node.name}`,
                  row,
                  pick.target,
                  unchecked,
               );
            }
            (picks[pick.target] ??= []).push(field.id);
            if (field.joinPath) joins.add(field.joinPath);
            answered.add(pick.target);
         }
      }
      const covered = Object.keys(picks)
         .map(Number)
         .sort((a, b) => a - b);
      if (covered.length === 0) continue;
      // A date field for the period the question names, on a card that
      // answers a target: marked, and no target's pick.
      for (const key of periodKeys) {
         const node = index.catalog.nodes.get(key);
         const rowKey =
            node && `${node.sourceKey}\u0000${node.kind}\u0000${node.name}`;
         if (!node || !rowKey || rows.has(rowKey)) continue;
         rows.set(rowKey, {
            ...projectEntity(
               entityAt(node, mp),
               request.environmentName,
               request.packageName,
            ),
            modelPath: mp,
            alsoLikely: PERIOD_FIELD_REASON,
         });
         order.push(rowKey);
      }
      covers.push(covered);
      clusters.push({
         query_from: { source: source.name, model_path: mp },
         sources: [{ source: source.name, joins: [...joins].sort() }],
         covers: covered,
         picks,
      });
   }

   for (const [t, fields] of uncheckedExamples) {
      const target = targetOf.get(t);
      if (!target) continue;
      for (const field of fields) {
         warnings.push(uncheckedExamplesWarning(target, field));
      }
   }

   // Every card is built under one model path per source.
   const stored = new Map<
      string,
      { summary: string; oneLineSummary: string }
   >();
   for (const source of index.catalog.sources.values()) {
      const line = index.summaries.get(source.key);
      if (!line) continue;
      for (const mp of source.modelPaths) {
         stored.set(sourceContextKey(mp, source.name), {
            summary: line,
            oneLineSummary: line,
         });
      }
   }
   const cards = toSourceResults(
      order.map((k) => rows.get(k)!),
      args.pkgIndex.sourceContext,
      request.environmentName,
      request.packageName,
      new Map(targets.map((t) => [t.index, t.text])),
      request.includeCode,
      args.pkgIndex.droppedSources,
      summaryViewFor(stored, request, []),
   );
   const coverage =
      covers.length > 1
         ? targets.map((t) => ({
              target_index: t.index,
              search_text: t.text,
              clusters: covers.map((c) => c.includes(t.index)),
           }))
         : undefined;
   return {
      sources: cards,
      clusters,
      ...(coverage ? { coverage } : {}),
      unresolved_targets: targets
         .filter((t) => !answered.has(t.index))
         .map((t) => ({
            target_index: t.index,
            target_type: t.type,
            search_text: t.text,
         })),
      warnings,
   };
}

/**
 * Each `source` target's hits among the kept sources, by target index: the
 * sources its own search found. Box 5 asks no pick call about them; every
 * one of them that box 6 serves is a result of the target, in served order.
 */
export function sourceTargetHits(
   index: FcjIndex,
   grouped: Grouped,
   targets: readonly Target[],
): Map<number, Set<string>> {
   const out = new Map<number, Set<string>>();
   for (const t of targets) {
      if (t.type !== "source") continue;
      const found = new Set<string>();
      for (const g of grouped.sources) {
         for (const o of g.offers.get(t.index) ?? []) {
            const node = index.catalog.nodes.get(o.hit.key);
            if (node?.kind === "source" && node.sourceKey === g.source)
               found.add(g.source);
         }
      }
      out.set(t.index, found);
   }
   return out;
}

/**
 * The stored values the value index matched for a dimension pick, as the
 * card carries them: for a `dimension` or `dimensional_value` target only,
 * at most 10, each with the target's text as its `searchText`.
 */
function matchedValuesFor(
   node: CatalogNode,
   target: Target | undefined,
   matched: ReadonlyArray<{ value: string; phrase?: string }> | undefined,
): Array<{ value: string; searchText: string }> {
   if (!target || node.kind !== "dimension" || !matched) return [];
   if (target.type !== "dimension" && target.type !== "dimensional_value")
      return [];
   return matched
      .slice(0, 10)
      .map((v) => ({ value: v.value, searchText: v.phrase ?? target.text }));
}

/**
 * The warning for a `dimension` target's example values that were not
 * checked against fields picked for it: fields whose values are not in the
 * index (not tagged #(index), or read under an access gate).
 */
export function uncheckedExamplesWarning(
   target: Target,
   field: string,
): string {
   const examples = (target.exampleValues ?? []).map((v) => JSON.stringify(v));
   const list =
      examples.length === 1
         ? examples[0]
         : `${examples.slice(0, -1).join(", ")} and ${examples[examples.length - 1]}`;
   return `${field} was picked for ${JSON.stringify(target.text)}, but its values are not indexed for search, so the example value${examples.length === 1 ? "" : "s"} ${list} ${examples.length === 1 ? "was" : "were"} not checked against it. Check with execute_query.`;
}

/** The stored values a dimension pick carries for a value target. */
async function valuesFor(
   args: Pick<
      FormatArgs,
      "request" | "environmentStore" | "valueFetcher" | "signal" | "identity"
   >,
   node: CatalogNode,
   owner: CatalogSource,
   target: Target | undefined,
   matched: ReadonlyArray<{ value: string; phrase?: string }> | undefined,
   warnings: string[],
   /** The field as the card names it, in a warning. */
   label = `${node.source}.${node.name}`,
   /**
    * A joined field: the card's source, its model path, and the join path
    * from it to `owner`. A query-time lookup reads through these.
    */
   via?: { source: CatalogSource; modelPath: string; path: string[] },
): Promise<Array<{ value: string; searchText: string }>> {
   if (!target || node.kind !== "dimension") return [];
   if (target.type !== "dimension" && target.type !== "dimensional_value")
      return [];
   const phrase = target.text;
   if (matched && matched.length > 0)
      return matchedValuesFor(node, target, matched);
   // A field picked for a value whose values were never read: say so,
   // rather than let it read as holding the value. Nothing says why it was
   // picked: the lists that offered it do not check that.
   if (target.type === "dimensional_value" && !owner.gated && !node.indexed) {
      warnings.push(
         `${label} was picked for ${JSON.stringify(phrase)}, but its values are not indexed (it is not tagged #(index)), so it is not confirmed to hold that value. Check its values with execute_query.`,
      );
      return [];
   }
   // A gated source's values are never in the shared index; a value target
   // asks the query path with the caller's givens instead.
   if (target.type !== "dimensional_value" || !owner.gated) return [];
   if (node.dataType && node.dataType !== "string") return [];
   const { request } = args;
   // Past the request's deadline nobody reads the answer: do not take a query slot.
   if (args.signal?.aborted) return [];
   const ownPath = fieldPathOf(node.entities[0] ?? node);
   // The source the query enters, whose gate it runs under.
   const entered = via?.source ?? owner;
   try {
      const got = await args.valueFetcher({
         environmentStore: args.environmentStore,
         environmentName: request.environmentName,
         packageName: request.packageName,
         modelPath: via?.modelPath ?? cardModelPath(owner, request),
         source: entered.name,
         // One name stays a string, as it always was; a path is a list.
         dimension: dimensionOf(via ? [...via.path, ...ownPath] : ownPath),
         limit: GATED_LOOKUP_LIMIT,
         ...(request.givens ? { givens: request.givens } : {}),
         ...(request.filterParams
            ? { filterParams: request.filterParams }
            : {}),
         timeoutMs: GATED_LOOKUP_TIMEOUT_MS,
         ...(args.identity ? { identity: args.identity } : {}),
         ...(args.signal ? { clientSignal: args.signal } : {}),
      });
      return matchValues(phrase, got.values).map((h) => ({
         value: h.value,
         searchText: phrase,
      }));
   } catch (error) {
      warnings.push(
         `The values of ${label} were not searched: ${(error instanceof Error ? error.message.slice(0, 200) : String(error)).replace(/\.+$/, "")}. ${entered.gated ? "The source has an access gate; send the givens it needs, or read its values with execute_query." : "Read its values with execute_query."}`,
      );
      return [];
   }
}
