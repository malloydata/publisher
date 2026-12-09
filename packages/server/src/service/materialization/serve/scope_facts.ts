// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What read admission reads of a query's source that does not depend on the
 * query, recorded at each bind commit for every named source of the model,
 * so a query looks it up instead of walking the author's IR:
 *
 * - what the source's entry-point gates and row scope read
 *   (`gateReadsOfSource`), for each set of stored sources an answer can
 *   read: the served copy's lane (the sources it re-roots), each bound table
 *   alone, and none; each bound table alone also under the lane's re-rooted
 *   sources, as a served copy answer that reads only that table is looked
 *   up;
 * - whether the source carries an `#(authorize)` or `#(access_filter)` gate
 *   anywhere beneath it (the source's half of `queryReadsAccess`);
 * - whether its entry point reads a row filter declared on a composite.
 *
 * Kept per model runtime, for the snapshot it was recorded over: a query
 * pinned to another snapshot, on a source written inline, or reading a pair
 * of sets no recorded walk answers walks as before.
 *
 * Each source keeps its walks, not one entry per pair of sets: a walk is
 * stored with the stored and re-rooted IDs it asked `has` about and which
 * of those its sets held, and answers any pair holding the same of them.
 * That rests on the invariant documented on `IdMembership`
 * (`reads/stored_upstream.ts`): every gate-read walk reads its sets only
 * through `has()` and is otherwise a pure function of the model. A walk
 * that iterates a set, takes its size, or reads state kept outside the
 * model would make these recorded answers wrong.
 */

import type { ModelDef } from "@malloydata/malloy";
import { parseAuthorizeAnnotation } from "../../authorize";
import { rowFilterOnComposite } from "../../composite_row_filter";
import { createEventLoopYielder } from "../../event_loop_yield";
import { resolveStructRefSource } from "../../governance/ir/prepared_query";
import type { Binding, Snapshot } from "../domain/binding";
import { gateReadsOfSource } from "../reads/gate_reads";
import type { GateReads } from "../reads/gate_reads_types";

/** One named source's flags. */
interface SourceFlags {
   /** The source carries a gate anywhere beneath it ({@link carriesAGate}). */
   readonly carriesGate: boolean;
   /** Its entry point reads a row filter declared on a composite. */
   readonly compositeRowFilter: boolean;
}

/** The served copy's lane 0: the stored sources it reads, and those it re-roots. */
export interface ScopeLane {
   readonly stored: ReadonlySet<string>;
   readonly rerooted: ReadonlySet<string>;
}

/** What a bind commit recorded for one model. */
export interface RecordedScope {
   readonly snapshot: Snapshot;
   /** The tables `snapshot` binds, for a snapshot rebuilt over the same ones. */
   readonly tables: string;
   readonly lane?: ScopeLane;
   readonly flags: ReadonlyMap<string, SourceFlags>;
   /** Each named source's gate reads. */
   readonly reads: ReadonlyMap<string, SourceReads>;
}

/**
 * One walk of a source's gate reads, by what it asked: the stored and
 * re-rooted IDs its walk asked `has` about, and which of those its sets
 * held. The walk reads its sets only through `has` and is otherwise a pure
 * function of the model, so any pair of sets holding exactly the same of
 * those IDs takes the same path and reads the same.
 */
interface AskedWalk {
   readonly askedStored: ReadonlySet<string>;
   readonly askedRerooted: ReadonlySet<string>;
   /** {@link heldKey} of the stored set over `askedStored`. */
   readonly heldStored: string;
   readonly heldRerooted: string;
   readonly reads: GateReads | undefined;
}

/** One named source's gate reads. */
interface SourceReads {
   /** Its reads name nothing a stored set could change: the first walk answers every pair. */
   readonly any: boolean;
   /** Its walks, the first over no stored set. */
   readonly walks: readonly AskedWalk[];
}

/**
 * A set of source IDs as a key: the JSON of its IDs, sorted. Never the IDs
 * joined by a separator: a quoted name may hold any character, so one ID
 * could spell two joined (`a\nb` against `a` and `b`).
 */
function idsKey(ids: Iterable<string>): string {
   return JSON.stringify([...ids].sort());
}

/** The IDs of `set` among `asked`, as a key. */
function heldKey(set: ReadonlySet<string>, asked: ReadonlySet<string>): string {
   const held: string[] = [];
   for (const id of set) if (asked.has(id)) held.push(id);
   return idsKey(held);
}

/** The walk of `source` that answers for `stored` and `rerooted`, if any. */
function walkFor(
   source: SourceReads,
   stored: ReadonlySet<string>,
   rerooted: ReadonlySet<string>,
): AskedWalk | undefined {
   return source.walks.find(
      (w) =>
         heldKey(stored, w.askedStored) === w.heldStored &&
         heldKey(rerooted, w.askedRerooted) === w.heldRerooted,
   );
}

const recorded = new WeakMap<object, RecordedScope>();

/** The key of a stored and a re-rooted set, as a pair. */
function setsKey(
   stored: ReadonlySet<string>,
   rerooted: ReadonlySet<string>,
): string {
   return `${idsKey(stored)}${idsKey(rerooted)}`;
}

/** Whether a source's gate reads name nothing any stored set could change. */
function readsNothing(r: GateReads | undefined): boolean {
   return (
      r !== undefined &&
      !r.unresolved &&
      !r.scoped &&
      !r.gated &&
      r.columns.length === 0 &&
      r.names.size === 0 &&
      r.entryPaths.length === 0
   );
}

/**
 * An empty set that keeps every ID it is asked about. The walk reads its
 * stored and re-rooted sets only through `has`, and is otherwise a pure
 * function of the model, so a walk over sets holding none of the IDs a walk
 * over two of these asked about takes the same path and returns the same
 * reads.
 */
class AskedSet extends Set<string> {
   readonly asked = new Set<string>();
   /** A set holding `of`'s IDs that keeps every ID it is asked about. */
   static over(of: ReadonlySet<string>): AskedSet {
      const s = new AskedSet();
      for (const id of of) s.add(id);
      return s;
   }
   override has(value: string): boolean {
      this.asked.add(value);
      return super.has(value);
   }
}

/**
 * Whether two gate reads hold the same values: arrays in order, sets as
 * sets, objects by their own keys (a key holding `undefined` differs from
 * an absent one, so only exact copies match).
 */
function sameReads(a: unknown, b: unknown): boolean {
   if (a === b) return true;
   if (typeof a !== "object" || typeof b !== "object") return false;
   if (a === null || b === null) return false;
   if (a instanceof Set || b instanceof Set) {
      if (!(a instanceof Set && b instanceof Set) || a.size !== b.size) {
         return false;
      }
      for (const x of a) if (!b.has(x)) return false;
      return true;
   }
   if (Array.isArray(a) || Array.isArray(b)) {
      return (
         Array.isArray(a) &&
         Array.isArray(b) &&
         a.length === b.length &&
         a.every((x, i) => sameReads(x, b[i]))
      );
   }
   const ka = Object.keys(a);
   if (ka.length !== Object.keys(b).length) return false;
   return ka.every(
      (k) =>
         Object.hasOwn(b, k) &&
         sameReads(
            (a as Record<string, unknown>)[k],
            (b as Record<string, unknown>)[k],
         ),
   );
}

/** Walks taken and reused since the last read; see {@link takeScopeFactWalksForTesting}. */
const walks = { walked: 0, reused: 0 };

/**
 * Visible for tests: how many gate-read walks recordings took over a bound
 * set, and how many reused a walk the source already took instead, since
 * the last call. Do NOT call from production code.
 */
export function takeScopeFactWalksForTesting(): {
   walked: number;
   reused: number;
} {
   const taken = { ...walks };
   walks.walked = 0;
   walks.reused = 0;
   return taken;
}

/**
 * Record, for `runtime`'s model, every named source's scope facts over the
 * tables `snapshot` binds. Called by each bind commit; never throws.
 *
 * A source is walked once over no stored set, and again over a pair of
 * sets only when no walk taken so far is answered by it (the pair holds
 * something else of that walk's asked IDs); otherwise that walk's reads
 * stand for it. A walk taken again that reads what an earlier one did
 * keeps the earlier one's object. The loop yields to the event loop
 * as it goes: a model with many sources and a snapshot with many bound
 * tables is otherwise one long main-thread task.
 */
export async function recordScopeFacts(
   runtime: object,
   args: { modelDef: ModelDef; snapshot: Snapshot; lane?: ScopeLane },
): Promise<void> {
   const { modelDef, snapshot, lane } = args;
   const yielder = createEventLoopYielder();
   const flags = new Map<string, SourceFlags>();
   const reads = new Map<string, SourceReads>();
   const empty = new Set<string>();
   // Every pair a source's reads are recorded over, the first (no stored
   // set) being its first walk's: each binding's set, alone and under the
   // lane's re-rooted sources, and the lane's own.
   const pairs = new Set<string>();
   const pairSets: [ReadonlySet<string>, ReadonlySet<string>][] = [];
   const addPair = (
      stored: ReadonlySet<string>,
      rerooted: ReadonlySet<string>,
   ) => {
      const key = setsKey(stored, rerooted);
      if (pairs.has(key)) return;
      pairs.add(key);
      pairSets.push([stored, rerooted]);
   };
   addPair(empty, empty);
   for (const b of snapshot.bindings as readonly Binding[]) {
      const set = new Set(b.sourceIDs ?? []);
      for (const rerooted of lane ? [empty, lane.rerooted] : [empty]) {
         addPair(set, rerooted);
      }
   }
   if (lane) addPair(lane.stored, lane.rerooted);
   for (const name of Object.keys(modelDef.contents ?? {})) {
      await yielder.maybeYield();
      const struct = resolveStructRefSource<unknown>(name, modelDef);
      if (struct === undefined) continue;
      flags.set(name, {
         carriesGate: carriesAGate(struct),
         compositeRowFilter: compositeOf(struct, modelDef),
      });
      const askedStored = new AskedSet();
      const askedRerooted = new AskedSet();
      const none = gateReadsOfSource(
         struct,
         modelDef,
         askedStored,
         askedRerooted,
      );
      const first: AskedWalk = {
         askedStored: askedStored.asked,
         askedRerooted: askedRerooted.asked,
         heldStored: idsKey([]),
         heldRerooted: idsKey([]),
         reads: none,
      };
      if (readsNothing(none)) {
         reads.set(name, { any: true, walks: [first] });
         continue;
      }
      const source = { any: false, walks: [first] };
      // The source's distinct reads so far, each once: a new walk's reads
      // are compared with these, not with every walk that shares one.
      const distinct: (GateReads | undefined)[] = [none];
      for (let i = 1; i < pairSets.length; i++) {
         const [set, rerooted] = pairSets[i];
         // A pair holding the same of some walk's asked IDs takes that
         // walk's path: the first walk's (none of them held) is today's
         // reuse, and any later walk's answers the pairs like it.
         if (walkFor(source, set, rerooted) !== undefined) {
            walks.reused++;
         } else {
            walks.walked++;
            const s = AskedSet.over(set);
            const r = AskedSet.over(rerooted);
            const over = gateReadsOfSource(struct, modelDef, s, r);
            // One copy of each distinct read per source.
            const at = distinct.findIndex((d) => sameReads(d, over));
            if (at < 0) distinct.push(over);
            source.walks.push({
               askedStored: s.asked,
               askedRerooted: r.asked,
               heldStored: heldKey(set, s.asked),
               heldRerooted: heldKey(rerooted, r.asked),
               reads: at < 0 ? over : distinct[at],
            });
         }
         await yielder.maybeYield();
      }
      reads.set(name, source);
   }
   recorded.set(runtime, {
      snapshot,
      tables: tablesOf(snapshot),
      ...(lane ? { lane } : {}),
      flags,
      reads,
   });
}

/** What the last bind commit recorded for `runtime`'s model over `snapshot`. */
export function scopeFactsOf(
   runtime: object | undefined,
   snapshot: object | undefined,
): RecordedScope | undefined {
   if (runtime === undefined) return undefined;
   const r = recorded.get(runtime);
   if (r === undefined || snapshot === undefined) return undefined;
   if (r.snapshot === snapshot) return r;
   // A snapshot rebuilt over the same tables (a model whose bindings are
   // set beside its package's) holds the same facts.
   return tablesOf(snapshot as Snapshot) === r.tables ? r : undefined;
}

const tablesMemo = new WeakMap<object, string>();

/**
 * The tables a snapshot binds, as a key: the facts read only these (and the
 * model), never the manifest's entries.
 */
function tablesOf(snapshot: Snapshot): string {
   let key = tablesMemo.get(snapshot);
   if (key === undefined) {
      key = snapshot.bindings
         .map((b) => (b as Binding).virtualHandle)
         .sort()
         .join("\n");
      tablesMemo.set(snapshot, key);
   }
   return key;
}

/**
 * The recorded gate reads of source `name` over the stored and re-rooted
 * sets, or `unrecorded`: those of the source's first walk that the pair
 * holds the same of what it asked, whether or not the bind recorded that
 * pair itself. Scans the source's walks, a few per source.
 */
export function recordedReads(
   facts: RecordedScope,
   name: string,
   stored: ReadonlySet<string>,
   rerooted: ReadonlySet<string>,
): GateReads | undefined | "unrecorded" {
   const source = facts.reads.get(name);
   if (source === undefined) return "unrecorded";
   if (source.any) return source.walks[0].reads;
   const walk = walkFor(source, stored, rerooted);
   return walk === undefined ? "unrecorded" : walk.reads;
}

/** Whether the entry point reads a row filter declared on a composite; fails closed. */
function compositeOf(struct: unknown, modelDef: unknown): boolean {
   try {
      return rowFilterOnComposite(struct, modelDef);
   } catch {
      return true;
   }
}

/** Max IR depth {@link carriesAGate} walks; past it, a gate is assumed. */
const MAX_GATE_WALK_DEPTH = 200;

/**
 * Whether a slice of IR carries an `#(authorize)` or `#(access_filter)`
 * note anywhere (the plan's gate walk, `referencesAuthorize`, read with the
 * same parser). Fails closed.
 */
export function carriesAGate(
   node: unknown,
   seen: WeakSet<object> = new WeakSet(),
   depth = 0,
): boolean {
   if (depth > MAX_GATE_WALK_DEPTH) return true;
   if (node === null || typeof node !== "object") return false;
   if (seen.has(node)) return false;
   seen.add(node);
   if (Array.isArray(node)) {
      return node.some((item) => carriesAGate(item, seen, depth + 1));
   }
   const record = node as Record<string, unknown>;
   for (const key of ["blockNotes", "notes"]) {
      const notes = record[key];
      if (!Array.isArray(notes)) continue;
      for (const note of notes) {
         const text =
            typeof note === "string"
               ? note
               : (note as { text?: unknown } | null)?.text;
         if (typeof text !== "string") continue;
         try {
            if (parseAuthorizeAnnotation(text) !== null) return true;
         } catch {
            return true;
         }
      }
   }
   return Object.values(record).some((v) => carriesAGate(v, seen, depth + 1));
}
