// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which stored upstream a column a walk reached is read from, so a string
 * read is judged against that upstream's recorded contract alone and never
 * against another stored table that happens to hold a column of the same
 * name. Pure.
 */

import { sha256Bytes } from "../../address/digest";

/**
 * A set of source IDs as a walk may read it: membership only.
 *
 * The invariant `scope_facts.ts` records on: every gate-read walk reads its
 * stored and re-rooted sets only through `has()`, and is otherwise a pure
 * function of the model. Such a walk asks the same questions, gets the same
 * answers and returns the same reads over any pair of sets that holds the
 * same of the IDs it asked about, so one recorded walk answers every such
 * pair, bound or not. A walk that took a set's size, iterated it, or read
 * state kept outside the model would break those recorded answers: keep this
 * type as narrow as it is.
 *
 * The invariant is the requirement; the recording also looks for walks
 * that break it and catches those whose difference shows while it records.
 * It takes each source's first walk twice and drops a source whose two
 * walks ask or read otherwise, and it keeps each source's walks as a tree
 * of their questions, dropping a source whose walks ask different questions
 * after the same answers. A dropped source records nothing, so read
 * admission walks it live. Neither check proves a walk pure.
 */
export type IdMembership = { has(id: string): boolean };

const queryKeys = new WeakMap<object, string>();

/**
 * A query's key: two queries have one key exactly when their JSON is equal,
 * whichever objects hold them. A walk asks for a query's key at every column
 * it resolves, and the JSON of a query over queries runs to megabytes, so
 * the key is taken once per query object and is a digest of that JSON,
 * never the text. A query changed in place after its key is taken keeps
 * that key: compiled IR is written only on a copy just cloned from it (the
 * gate graft, `query_governor.ts`), whose objects have no key yet.
 */
export function queryKey(query: unknown): string {
   const held = query !== null && typeof query === "object";
   if (held) {
      const known = queryKeys.get(query);
      if (known !== undefined) return known;
   }
   // Its own JSON, kept: a per-process memo key over the IR as Malloy built it.
   const key = sha256Bytes(JSON.stringify(query) ?? "").toString("base64");
   if (held) queryKeys.set(query, key);
   return key;
}

const querySourcesMemo = new WeakMap<object, Map<string, string[]>>();

/**
 * The model's query-shaped sources by their query's key ({@link queryKey}),
 * in model order.
 * Built once per model and never from a stored set, so a walk asks its
 * stored set only about the sources whose query it is looking up
 * (`scope_facts.ts` reuses a walk for every set holding none of them).
 */
export function querySourceIDs(modelDef: unknown): Map<string, string[]> {
   if (modelDef === null || typeof modelDef !== "object") return new Map();
   let out = querySourcesMemo.get(modelDef);
   if (out) return out;
   out = new Map();
   const contents =
      (modelDef as { contents?: Record<string, unknown> }).contents ?? {};
   for (const c of Object.values(contents)) {
      const d = c as { sourceID?: unknown; query?: unknown } | undefined;
      if (typeof d?.sourceID !== "string" || d.query === undefined) continue;
      const q = queryKey(d.query);
      out.set(q, [...(out.get(q) ?? []), d.sourceID]);
   }
   querySourcesMemo.set(modelDef, out);
   return out;
}

/**
 * Resolves the owner of a column (the source whose fields hold it) to the
 * sourceID in `stored` whose table holds it: the owner's own ID, the stored
 * source it `extend`s (however many extends deep), or the stored
 * query-shaped source whose query it carries unchanged. Undefined when the
 * owner reaches none, which a judge of the read must refuse.
 */
export function storedUpstreamResolver(
   modelDef: unknown,
   stored: IdMembership,
): (owner: unknown) => string | undefined {
   let byID: Map<string, unknown> | undefined;
   const index = () => {
      byID = new Map();
      const contents =
         (modelDef as { contents?: Record<string, unknown> } | undefined)
            ?.contents ?? {};
      for (const c of Object.values(contents)) {
         const d = c as { sourceID?: unknown } | undefined;
         if (typeof d?.sourceID === "string") byID.set(d.sourceID, d);
      }
   };
   return (owner) => {
      let at = owner as
         | { sourceID?: unknown; extends?: unknown; query?: unknown }
         | undefined;
      for (let depth = 0; at !== undefined && depth < 32; depth++) {
         if (typeof at.sourceID === "string" && stored.has(at.sourceID)) {
            return at.sourceID;
         }
         if (byID === undefined) index();
         if (at.query !== undefined) {
            // The last stored one in model order, as the index kept before.
            const id = (
               querySourceIDs(modelDef).get(queryKey(at.query)) ?? []
            ).findLast((x) => stored.has(x));
            if (id !== undefined) return id;
         }
         if (typeof at.extends !== "string") return undefined;
         if (stored.has(at.extends)) return at.extends;
         at = byID!.get(at.extends) as typeof at;
      }
      return undefined;
   };
}
