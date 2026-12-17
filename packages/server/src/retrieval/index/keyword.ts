// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An in-process BM25 keyword index over the catalog. It ranks beside
 * embedding closeness in the find stage and the two are fused by rank,
 * because each finds what the other misses: closeness finds "revenue" for
 * "sales", keywords find `cust_id` for "customer id" and a rare word a
 * vector smears. Rebuilt in memory when the catalog is; nothing is stored.
 *
 * It matches the hosted get_context's index: each document has weighted
 * columns, each column is
 * scored by BM25 on its own, and a document's score is the weighted sum.
 *
 * - A field: its name (1.0), its name again as the hosted readable name,
 *   which is the name itself (0.4), and its full doc (0.2).
 * - A source: its name (1.0), its one-line summary (0.4) and its doc (0.2).
 *
 * Fields and sources are separate indexes, as they are hosted, so a field's
 * words never change how a source scores.
 *
 * Names are split the way a person reads them (`cust_id` is "cust id",
 * `totalSales` is "total sales"), words are lowercased and reduced by a
 * light stemmer, and common English words are dropped.
 */

const STOPWORDS = new Set(
   (
      "a an and are as at be by for from has have how i in is it its many much of on or per " +
      "that the their this to was what when where which who why with each all any do does " +
      "me my show give get list tell find number total count"
   ).split(" "),
);

/** Reduce a word to a stem: enough to make "orders" meet "order" and "shipped" meet "ship". */
export function stem(word: string): string {
   let w = word;
   if (w.length > 4 && w.endsWith("ies")) w = `${w.slice(0, -3)}y`;
   else if (w.length > 4 && w.endsWith("sses")) w = w.slice(0, -2);
   else if (
      w.length > 3 &&
      w.endsWith("s") &&
      !w.endsWith("ss") &&
      !w.endsWith("us")
   )
      w = w.slice(0, -1);
   let cut = false;
   if (w.length > 5 && w.endsWith("ing")) {
      w = w.slice(0, -3);
      cut = true;
   } else if (w.length > 4 && w.endsWith("ed")) {
      w = w.slice(0, -2);
      cut = true;
   }
   // "shipped" -> "shipp" -> "ship"; "running" -> "runn" -> "run".
   if (
      cut &&
      w.length > 3 &&
      /([b-df-hj-np-tv-z])\1$/.test(w) &&
      !w.endsWith("ll") &&
      !w.endsWith("ss")
   ) {
      w = w.slice(0, -1);
   }
   return w;
}

/** The terms of a text: split, lowercased, stopwords dropped, stemmed. */
export function terms(text: string): string[] {
   return text
      .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
      .toLowerCase()
      .split(/[^a-z0-9]+/)
      .filter((w) => w.length > 0 && !STOPWORDS.has(w))
      .map(stem);
}

interface KeywordHit {
   key: string;
   score: number;
}

const K1 = 1.2;
const B = 0.75;

/** One column of a {@link KeywordIndex}: its documents' terms and their statistics. */
class Column {
   readonly tf: Array<Map<string, number>> = [];
   readonly len: number[] = [];
   readonly df = new Map<string, number>();
   avgLen = 0;

   add(text: string): void {
      const tf = new Map<string, number>();
      const ts = terms(text);
      for (const t of ts) tf.set(t, (tf.get(t) ?? 0) + 1);
      for (const t of tf.keys()) this.df.set(t, (this.df.get(t) ?? 0) + 1);
      this.tf.push(tf);
      this.len.push(ts.length);
   }

   finish(): void {
      const total = this.len.reduce((a, b) => a + b, 0);
      this.avgLen = this.len.length > 0 ? total / this.len.length : 0;
   }

   /** BM25 of document `i` for the query terms `q`. */
   score(i: number, q: readonly string[], n: number): number {
      const tf = this.tf[i]!;
      let score = 0;
      for (const t of q) {
         const f = tf.get(t);
         if (!f) continue;
         const df = this.df.get(t) ?? 0;
         const idf = Math.log(1 + (n - df + 0.5) / (df + 0.5));
         const norm =
            1 - B + B * (this.avgLen > 0 ? this.len[i]! / this.avgLen : 1);
         score += idf * ((f * (K1 + 1)) / (f + K1 * norm));
      }
      return score;
   }
}

/** A BM25 index over documents of weighted columns. */
export class KeywordIndex {
   private readonly keys: string[] = [];
   private readonly columns: Column[];

   constructor(
      readonly weights: readonly number[],
      entries: Iterable<{ key: string; columns: readonly string[] }>,
   ) {
      this.columns = weights.map(() => new Column());
      for (const { key, columns } of entries) {
         this.keys.push(key);
         this.columns.forEach((c, i) => c.add(columns[i] ?? ""));
      }
      for (const c of this.columns) c.finish();
   }

   get size(): number {
      return this.keys.length;
   }

   /**
    * Weighted BM25 scores of the documents `allow` admits, best first, ties
    * by key. A document with no query term is left out.
    */
   search(query: string, allow: (key: string) => boolean): KeywordHit[] {
      const q = [...new Set(terms(query))];
      if (q.length === 0) return [];
      const n = this.keys.length;
      const hits: KeywordHit[] = [];
      this.keys.forEach((key, i) => {
         if (!allow(key)) return;
         let score = 0;
         this.columns.forEach((c, ci) => {
            score += this.weights[ci]! * c.score(i, q, n);
         });
         if (score > 0) hits.push({ key, score });
      });
      return hits.sort(
         (a, b) =>
            b.score - a.score || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
      );
   }
}

/** The hosted index's field columns: name, readable name (the name), doc. */
export const FIELD_KEYWORD_WEIGHTS = [1.0, 0.4, 0.2] as const;
/** The hosted index's source columns: name, one-line summary, doc. */
export const SOURCE_KEYWORD_WEIGHTS = [1.0, 0.4, 0.2] as const;

/** The catalog's two keyword indexes, searched as one: a target admits one kind or the other. */
export class CatalogKeywordIndex {
   constructor(
      private readonly fields: KeywordIndex,
      private readonly sources: KeywordIndex,
   ) {}

   get size(): number {
      return this.fields.size + this.sources.size;
   }

   search(query: string, allow: (key: string) => boolean): KeywordHit[] {
      return [
         ...this.fields.search(query, allow),
         ...this.sources.search(query, allow),
      ].sort(
         (a, b) =>
            b.score - a.score || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
      );
   }
}
