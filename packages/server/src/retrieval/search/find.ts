// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Box 3, search: for each Query, the N nodes of the right type in the
 * request's scope most likely to be what its target asks for, its Hits. No
 * structure yet and no model call.
 *
 * Up to four ranked lists per target, fused by reciprocal rank (k = 60):
 *
 * - closeness: the cosine of the phrase against every embedding row of a
 *   node of the right kind, best row per node;
 * - keyword: BM25 over the same nodes' texts;
 * - value hits by spelling (`dimensional_value` targets only): the
 *   dimensions whose stored values match the target's text as written;
 * - value hits by meaning (`valueEmbeddings`, `dimensional_value` targets
 *   only): the dimensions whose stored values are close in embedding to the
 *   target's text, so "sneakers" finds the dimension that stores
 *   "Athletic Shoes".
 *
 * A `dimension` target's text describes a field and is never searched as a
 * value. Its `exampleValues` are: each is searched by spelling and by
 * meaning as a value target's text is, so a dimension holding one is on the
 * value lists for the target, and each value it matched names the example.
 *
 * A `source` target's hits are sources. Its closeness list ranks the
 * embedding rows of the source and of every field of it, of any kind, and
 * folds each to its source (the source's best row), so a source whose doc
 * is silent is still found by its fields; its keyword list ranks the
 * sources' own texts.
 *
 * Fusing by rank, not by score, because the scores are not on one
 * scale: a cosine of 0.6 and a BM25 of 7 say nothing about each other, while
 * "first on both lists" means the same on any package. There is no floor and
 * no per-source window: the only cut is N per target, so this is the one
 * stage that can lose a field for text reasons, and recall at N is its
 * measurement.
 */

import type { CatalogNode } from "../model/catalog";
import type { FcjIndex } from "../index/index_build";
import type { ValueAllow, ValueMatch } from "../index/values_index";
import { bestFacet } from "../index/vectors";

/** The reciprocal-rank constant; 60 is the value the method was published with. */
const RRF_K = 60;

/** How deep each list is read before fusing. */
const LIST_DEPTH = 200;

type TargetType =
   | "source"
   | "dimension"
   | "measure"
   | "view"
   | "join"
   | "dimensional_value";

/** One search target of the Call, as the engine works on it. */
export interface Target {
   /** Position in the caller's `search_targets`. */
   index: number;
   type: TargetType;
   text: string;
   /** Node kinds the target may return. */
   kinds: readonly string[];
   /**
    * A `dimension` target's example values: values the user named that the
    * field should hold, searched as a value target's text is.
    */
   exampleValues?: readonly string[];
}

/** The node kinds each target type selects. */
export const KINDS_BY_TARGET: Record<TargetType, readonly string[]> = {
   source: ["source"],
   dimension: ["dimension"],
   measure: ["measure"],
   view: ["view", "query"],
   join: ["join"],
   dimensional_value: ["dimension"],
};

/** What box 3 searches for one target (built by box 2, queries.ts). */
export interface Query {
   target: Target;
   /** The target's text as a unit vector; absent without an embedding provider. */
   vector?: Float32Array;
   /** Each of the target's `exampleValues` as a unit vector, in their order. */
   exampleVectors?: Float32Array[];
}

/** One node a target's search found, with its rank on each list that found it. */
export interface Hit {
   key: string;
   /** Fused score: the sum of 1 / (k + rank) over the lists the node is on. */
   score: number;
   /** 1-based rank in each list it is on. */
   ranks: {
      close?: number;
      keyword?: number;
      value?: number;
      valueMeaning?: number;
   };
   cosine?: number;
   /** The embedding row that gave the cosine (`derived`, `q1`, ...). */
   facet?: string;
   bm25?: number;
   /**
    * The stored values that nominated it, best first: spelling, then
    * meaning. For a `dimension` target's example values, each names the
    * example it matched (`phrase`).
    */
   values?: Array<ValueMatch & { phrase?: string }>;
   valueScore?: number;
   /** The best cosine of a stored value it holds, spread-divided, when meaning nominated it. */
   valueMeaningScore?: number;
}

/** One target's hits, best first. */
export interface Hits {
   target: Target;
   candidates: Hit[];
   /** Length of each list before fusing, for the trace. */
   lists: {
      close: number;
      keyword: number;
      value: number;
      valueMeaning: number;
   };
   /** The phrases the value index was asked about by spelling. */
   valuePhrases: string[];
   /** The phrases it was asked about by meaning (those with a vector). */
   meaningPhrases: string[];
}

/**
 * The phrases a target asks the value index about, by spelling and by
 * meaning: a `dimensional_value` target's text as written, a `dimension`
 * target's example values, and nothing for any other target.
 */
function valuePhrasesOf(target: Target): string[] {
   if (target.type === "dimensional_value")
      return target.text.trim() !== "" ? [target.text] : [];
   if (target.type === "dimension") return [...(target.exampleValues ?? [])];
   return [];
}

/** Fuse ranked key lists by reciprocal rank; ties by key. */
export function fuseByRank(
   lists: ReadonlyArray<readonly string[]>,
   k = RRF_K,
): Array<{ key: string; score: number; ranks: number[] }> {
   const out = new Map<string, { score: number; ranks: number[] }>();
   lists.forEach((list, li) => {
      list.forEach((key, i) => {
         const entry = out.get(key) ?? {
            score: 0,
            ranks: new Array(lists.length).fill(0),
         };
         entry.score += 1 / (k + i + 1);
         entry.ranks[li] = i + 1;
         out.set(key, entry);
      });
   });
   return [...out.entries()]
      .map(([key, v]) => ({ key, ...v }))
      .sort(
         (a, b) =>
            b.score - a.score || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
      );
}

/**
 * Score every node `allow` admits against one target, by the four lists.
 */
export function rankTarget(
   index: FcjIndex,
   target: Target,
   query: Float32Array | undefined,
   allow: (node: CatalogNode) => boolean,
   options: {
      keyword: boolean;
      values: boolean;
      depth: number;
      /** Match value phrases by meaning (`valueEmbeddings`); needs `query`. */
      valueMeaning?: boolean;
      /**
       * The partition key the caller's givens name for a dimension's source
       * (callerKeyOf). A value stored under a key matches only that key.
       */
      callerKey?: (dimension: string) => string | undefined;
      /** A `dimension` target's example values' vectors (Query.exampleVectors). */
      exampleVectors?: readonly Float32Array[];
   },
): Omit<Hits, "target"> & { all: Hit[] } {
   const admitted = new Map<string, CatalogNode>();
   for (const node of index.catalog.nodes.values()) {
      if (target.kinds.includes(node.kind) && allow(node))
         admitted.set(node.key, node);
   }
   // A value target's phrase is the value; how close it is to a field's name
   // says little, so it ranks by values and keywords only.
   const useClose = target.type !== "dimensional_value" && query !== undefined;
   const close: Array<{ key: string; cosine: number; facet: string }> = [];
   if (useClose) {
      if (target.type === "source") {
         close.push(...closeBySource(index, query, admitted, allow));
      } else {
         for (const key of admitted.keys()) {
            const best = bestFacet(query, index.vectors.get(key));
            if (best)
               close.push({ key, cosine: best.score, facet: best.facet });
         }
      }
      close.sort((a, b) => b.cosine - a.cosine || (a.key < b.key ? -1 : 1));
   }
   const keyword = options.keyword
      ? index.keyword.search(target.text, (k) => admitted.has(k))
      : [];
   const phrases = options.values ? valuePhrasesOf(target) : [];
   const valueAllow: ValueAllow = (d, key) =>
      admitted.has(d) && (key === undefined || options.callerKey?.(d) === key);
   const nominations =
      phrases.length > 0 ? index.values.nominate(phrases, valueAllow) : [];
   // By meaning: a value target's one phrase is its text, so its vector is
   // `query`; a dimension target's examples have vectors of their own.
   const vectors =
      target.type === "dimensional_value"
         ? phrases.map(() => query)
         : (options.exampleVectors ?? []);
   const meaning: Array<{ phrase: string; vec: Float32Array }> =
      options.valueMeaning && index.values.embedded > 0
         ? phrases.flatMap((phrase, i) =>
              vectors[i] ? [{ phrase, vec: vectors[i]! }] : [],
           )
         : [];
   const meaningNoms =
      meaning.length > 0
         ? index.values.nominateByMeaning(meaning, valueAllow)
         : [];
   const closeTop = close.slice(0, options.depth);
   const keywordTop = keyword.slice(0, options.depth);
   const valueTop = nominations.slice(0, options.depth);
   const meaningTop = meaningNoms.slice(0, options.depth);
   const fused = fuseByRank([
      closeTop.map((c) => c.key),
      keywordTop.map((c) => c.key),
      valueTop.map((c) => c.dimension),
      meaningTop.map((c) => c.dimension),
   ]);
   const closeBy = new Map(closeTop.map((c) => [c.key, c]));
   const keywordBy = new Map(keywordTop.map((c) => [c.key, c]));
   const valueBy = new Map(valueTop.map((c) => [c.dimension, c]));
   const meaningBy = new Map(meaningTop.map((c) => [c.dimension, c]));
   const all = fused.map<Hit>((f) => {
      const c = closeBy.get(f.key);
      const kw = keywordBy.get(f.key);
      const v = valueBy.get(f.key);
      const mv = meaningBy.get(f.key);
      const matches = withPhrases(
         target,
         mergeMatches(v?.matches, mv?.matches),
         (phrase) =>
            index.values.nominate([phrase], (d, key) =>
               d === f.key ? valueAllow(d, key) : false,
            ),
         meaning,
         (m) =>
            index.values.nominateByMeaning([m], (d, key) =>
               d === f.key ? valueAllow(d, key) : false,
            ),
      );
      return {
         key: f.key,
         score: f.score,
         ranks: {
            ...(f.ranks[0] ? { close: f.ranks[0] } : {}),
            ...(f.ranks[1] ? { keyword: f.ranks[1] } : {}),
            ...(f.ranks[2] ? { value: f.ranks[2] } : {}),
            ...(f.ranks[3] ? { valueMeaning: f.ranks[3] } : {}),
         },
         ...(c ? { cosine: round4(c.cosine), facet: c.facet } : {}),
         ...(kw ? { bm25: round4(kw.score) } : {}),
         ...(matches ? { values: matches } : {}),
         ...(v ? { valueScore: v.score } : {}),
         ...(mv ? { valueMeaningScore: mv.score } : {}),
      };
   });
   return {
      candidates: all,
      all,
      lists: {
         close: close.length,
         keyword: keyword.length,
         value: nominations.length,
         valueMeaning: meaningNoms.length,
      },
      valuePhrases: phrases,
      meaningPhrases: meaning.map((m) => m.phrase),
   };
}

/**
 * A `source` target's closeness list: every admitted source scored by the
 * best embedding row of the source itself or of any field it holds (its
 * own fields and record members, of every kind; not a field reached through
 * a join, which belongs to the source it was reached on). The facet names
 * the row's node when it is a field's (`dimension:...#derived`).
 */
function closeBySource(
   index: FcjIndex,
   query: Float32Array,
   admitted: ReadonlyMap<string, CatalogNode>,
   allow: (node: CatalogNode) => boolean,
): Array<{ key: string; cosine: number; facet: string }> {
   // The admitted sources, by the source key their fields carry.
   const sourceNode = new Map(
      [...admitted.values()].map((n) => [n.sourceKey, n.key]),
   );
   const best = new Map<string, { cosine: number; facet: string }>();
   for (const node of index.catalog.nodes.values()) {
      const key = sourceNode.get(node.sourceKey);
      if (key === undefined || node.joinPath) continue;
      if (node.kind !== "source" && !allow(node)) continue;
      const row = bestFacet(query, index.vectors.get(node.key));
      if (!row) continue;
      const prev = best.get(key);
      if (prev && prev.cosine >= row.score) continue;
      best.set(key, {
         cosine: row.score,
         facet: node.kind === "source" ? row.facet : `${node.id}#${row.facet}`,
      });
   }
   return [...best].map(([key, b]) => ({ key, ...b }));
}

/**
 * A `dimension` target's matched values, each naming the example value it
 * matched (`phrase`): the first example, in the caller's order, that
 * matches it on this dimension by spelling, else by meaning. Unchanged for
 * any other target, and when the target has one example.
 */
function withPhrases(
   target: Target,
   matches: ValueMatch[] | undefined,
   bySpelling: (phrase: string) => Array<{ matches: ValueMatch[] }>,
   meaning: ReadonlyArray<{ phrase: string; vec: Float32Array }>,
   byMeaning: (m: {
      phrase: string;
      vec: Float32Array;
   }) => Array<{ matches: ValueMatch[] }>,
): Array<ValueMatch & { phrase?: string }> | undefined {
   const examples = target.type === "dimension" ? target.exampleValues : [];
   if (!matches || !examples?.length) return matches;
   if (examples.length === 1)
      return matches.map((m) => ({ ...m, phrase: examples[0] }));
   const phraseOf = new Map<string, string>();
   for (const phrase of examples) {
      for (const nom of bySpelling(phrase))
         for (const m of nom.matches)
            if (!phraseOf.has(m.value)) phraseOf.set(m.value, phrase);
   }
   for (const m of meaning) {
      for (const nom of byMeaning(m))
         for (const x of nom.matches)
            if (!phraseOf.has(x.value)) phraseOf.set(x.value, m.phrase);
   }
   return matches.map((m) => ({
      ...m,
      phrase: phraseOf.get(m.value) ?? examples[0],
   }));
}

/** Spelling matches first, then meaning matches of other values; at most 10. */
function mergeMatches(
   spelling: readonly ValueMatch[] | undefined,
   meaning: readonly ValueMatch[] | undefined,
): ValueMatch[] | undefined {
   if (!spelling && !meaning) return undefined;
   const seen = new Set((spelling ?? []).map((m) => m.value));
   return [
      ...(spelling ?? []),
      ...(meaning ?? []).filter((m) => !seen.has(m.value)),
   ].slice(0, 10);
}

function round4(x: number): number {
   return Math.round(x * 10_000) / 10_000;
}

/** Hits kept per target: the cut of box 3, and what box 4 groups by source. */
export const HITS_PER_TARGET = 30;

/**
 * Box 3, search: each Query's hits over the nodes box 1's scope admits, best
 * first, at most {@link HITS_PER_TARGET}. The one outside system it reads is
 * the index. A `dimensional_value` target pinned to one dimension
 * (`scopes[].entity_name`) is that dimension, whether or not the value index
 * holds its values (see {@link withPinnedDimensions}).
 */
export function search(args: {
   index: FcjIndex;
   queries: readonly Query[];
   /** Box 1's scope: whether a node may be searched. */
   allow: (node: CatalogNode) => boolean;
   /** Rank by stored values (`retrieval.fcj.values`). */
   values: boolean;
   /** Match value phrases by meaning (`valueEmbeddings`). */
   valueMeaning: boolean;
   /**
    * The partition key the caller's givens name for a dimension's source
    * (callerKeyOf). A value stored under a key matches only that key.
    */
   callerKey?: (dimension: string) => string | undefined;
   /** The pinned dimension of the request's scope, when there is one. */
   pinned?: boolean;
}): Hits[] {
   const hits = args.queries.map(({ target, vector, exampleVectors }) => {
      const ranked = rankTarget(args.index, target, vector, args.allow, {
         keyword: true,
         values: args.values,
         depth: LIST_DEPTH,
         ...(args.valueMeaning ? { valueMeaning: true } : {}),
         ...(args.callerKey ? { callerKey: args.callerKey } : {}),
         ...(exampleVectors ? { exampleVectors } : {}),
      });
      return {
         target,
         candidates: ranked.all.slice(0, HITS_PER_TARGET),
         lists: ranked.lists,
         valuePhrases: ranked.valuePhrases,
         meaningPhrases: ranked.meaningPhrases,
      };
   });
   return args.pinned
      ? withPinnedDimensions(args.index, hits, args.allow)
      : hits;
}

/**
 * The column-known value search: a `dimensional_value` target on a request
 * whose scope pins one dimension is that dimension, whether or not the value
 * index holds its values. A gated source's values are never in the index, so
 * this is the only way its dimension becomes a hit; box 6 then reads its
 * values through the query path with the caller's givens.
 */
export function withPinnedDimensions(
   index: FcjIndex,
   hits: Hits[],
   allow: (node: CatalogNode) => boolean,
): Hits[] {
   return hits.map((r) => {
      if (r.target.type !== "dimensional_value" || r.candidates.length > 0) {
         return r;
      }
      const pinned = [...index.catalog.nodes.values()].filter(
         (n) => n.kind === "dimension" && !n.joinPath && allow(n),
      );
      return {
         ...r,
         candidates: pinned.map((n) => ({
            key: n.key,
            score: 1 / 61,
            ranks: {},
         })),
      };
   });
}
