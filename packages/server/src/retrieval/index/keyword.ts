// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An in-process BM25 keyword index over the catalog's search texts. It ranks
 * beside embedding closeness in the find stage and the two are fused by rank,
 * because each finds what the other misses: closeness finds "revenue" for
 * "sales", keywords find `cust_id` for "customer id" and a rare word a
 * vector smears. Rebuilt in memory when the catalog is; nothing is stored.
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

/**
 * Kept as one list per term, not one map per document: a catalog has
 * thousands of short documents, and a map for each weighs many times what it
 * holds.
 */
export class KeywordIndex {
   private readonly keys: string[] = [];
   private readonly lengths: Uint32Array;
   private readonly avgLen: number;
   private readonly places = new Map<string, number>();
   /** Where the list of the term at each place begins in `postings`; it ends where the next begins. */
   private readonly starts: Uint32Array;
   /** Pairs: a document's position in `keys`, and how often it has the term. */
   private readonly postings: Uint32Array;

   constructor(entries: Iterable<{ key: string; text: string }>) {
      const found = new Map<string, number[]>();
      const lengths: number[] = [];
      let total = 0;
      let numbers = 0;
      for (const { key, text } of entries) {
         const doc = this.keys.length;
         const tf = new Map<string, number>();
         const ts = terms(text);
         for (const t of ts) tf.set(t, (tf.get(t) ?? 0) + 1);
         for (const [t, f] of tf) {
            const list = found.get(t);
            if (list) list.push(doc, f);
            else found.set(t, [doc, f]);
         }
         numbers += 2 * tf.size;
         this.keys.push(key);
         lengths.push(ts.length);
         total += ts.length;
      }
      this.lengths = Uint32Array.from(lengths);
      this.avgLen = this.keys.length > 0 ? total / this.keys.length : 0;
      this.postings = new Uint32Array(numbers);
      this.starts = new Uint32Array(found.size + 1);
      let end = 0;
      for (const [t, list] of found) {
         this.postings.set(list, end);
         end += list.length;
         this.places.set(t, this.places.size);
         this.starts[this.places.size] = end;
      }
   }

   get size(): number {
      return this.keys.length;
   }

   /**
    * BM25 scores of the documents `allow` admits, best first, ties by key.
    * A document with no query term is left out.
    */
   search(query: string, allow: (key: string) => boolean): KeywordHit[] {
      const n = this.keys.length;
      const scores = new Map<number, number>();
      for (const t of new Set(terms(query))) {
         const place = this.places.get(t);
         if (place === undefined) continue;
         const from = this.starts[place]!;
         const to = this.starts[place + 1]!;
         const df = (to - from) / 2;
         const idf = Math.log(1 + (n - df + 0.5) / (df + 0.5));
         for (let i = from; i < to; i += 2) {
            const doc = this.postings[i]!;
            const f = this.postings[i + 1]!;
            const norm =
               1 -
               B +
               B * (this.avgLen > 0 ? this.lengths[doc]! / this.avgLen : 1);
            scores.set(
               doc,
               (scores.get(doc) ?? 0) +
                  idf * ((f * (K1 + 1)) / (f + K1 * norm)),
            );
         }
      }
      const hits: KeywordHit[] = [];
      for (const [doc, score] of scores) {
         const key = this.keys[doc]!;
         if (allow(key)) hits.push({ key, score });
      }
      return hits.sort(
         (a, b) =>
            b.score - a.score || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
      );
   }
}
