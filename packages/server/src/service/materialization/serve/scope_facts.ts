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
 * Kept in the version's facts of the model, for the snapshot it was recorded over: a query
 * pinned to another snapshot, on a source written inline, or reading a pair
 * of sets no recorded walk answers walks as before.
 *
 * Each source keeps a decision tree of its walks' own questions, not one
 * entry per pair of sets. A gate-read walk reads its stored and re-rooted
 * sets only through `has()` and is otherwise a pure function of the model
 * (the invariant documented on `IdMembership`, `reads/stored_upstream.ts`),
 * so the next question a walk asks is decided by the answers it got so far:
 * a node is one question (which set, which ID), its two children the
 * question asked next on each answer, and a leaf the reads the walk
 * returned. A lookup asks the query's own sets the same questions from the
 * root and stops at a leaf, or at a missing child (unrecorded). Recording
 * does the same descent for each pair of sets and walks only where it stops
 * short.
 *
 * The invariant is the requirement: a recorded answer equals the walk's
 * because the walk is a pure function of the model and its answers. The
 * recording also looks for a walk that is not, two ways, and catches one
 * whose difference shows while it records: each source's first walk is
 * taken twice and must ask the same questions and read the same, and a walk
 * whose questions leave the path its answers lead to was not decided by
 * them. Either way that source records nothing, flags included, and read
 * admission walks it live (see {@link RecordedScopeFacts}). Neither check
 * proves a walk pure: one whose outside state changes only after these
 * walks would pass them.
 */

import type { ModelDef } from "@malloydata/malloy";
import { parseAuthorizeAnnotation } from "../../governance/authorize";
import { rowFilterOnComposite } from "../../governance/composite_row_filter";
import { errorCodeOf } from "../../../error_code";
import { assertTestSeam } from "../../../test_seam";
import { createEventLoopYielder } from "../../core/event_loop_yield";
import { resolveStructRefSource } from "../../model/ir/prepared_query";
import { type ModelFacts, versionFact } from "../../model/version_facts";
import type { Binding, Snapshot } from "../domain/binding";
import { gateReadsOfSource } from "../reads/gate_reads";
import type { GateReads } from "../reads/gate_reads_types";
import type { IdMembership } from "../reads/stored_upstream";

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
   /** Each named source's gate reads; a source missing here is unrecorded. */
   readonly reads: ReadonlyMap<string, SourceReads>;
}

/** Which of a walk's two sets a question asks. */
type Which = "stored" | "rerooted";

/** One question a walk asked: does `which` set hold `id`? */
interface Question {
   readonly which: Which;
   readonly id: string;
}

/** A question in a source's tree, and what was asked next on each answer. */
interface AskNode extends Question {
   yes?: TreeNode;
   no?: TreeNode;
}

/** Where a walk ended: the reads it returned. */
interface Leaf {
   readonly reads: GateReads | undefined;
}

type TreeNode = AskNode | Leaf;

function isLeaf(node: TreeNode): node is Leaf {
   return !("which" in node);
}

/** One named source's gate reads. */
type SourceReads =
   /** Its reads name nothing a stored set could change: they answer every pair. */
   | { readonly any: true; readonly reads: GateReads | undefined }
   /** Its walks' questions, from the first asked. */
   | { readonly any: false; readonly root: TreeNode };

/**
 * A walk's two sets, keeping each distinct question it asks and its answer
 * in the order asked. Asking the same ID of the same set again is not a new
 * question: the answer cannot change.
 */
class QuestionLog {
   readonly asked: (Question & { readonly answer: boolean })[] = [];
   private readonly answers = { stored: new Map(), rerooted: new Map() } as {
      [W in Which]: Map<string, boolean>;
   };
   constructor(private readonly sets: { [W in Which]: ReadonlySet<string> }) {}
   /** The set `which` as the walk reads it. */
   membership(which: Which): IdMembership {
      return {
         has: (id: string) => {
            const known = this.answers[which].get(id);
            if (known !== undefined) return known;
            const answer = this.sets[which].has(id);
            this.answers[which].set(id, answer);
            this.asked.push({ which, id, answer });
            return answer;
         },
      };
   }
}

/**
 * Where the query's sets lead in `root`: the leaf they reach, or the node
 * and answer whose child no walk recorded. Asks each set only the tree's
 * questions on that path.
 */
function descend(
   root: TreeNode,
   sets: { [W in Which]: ReadonlySet<string> },
): { leaf: Leaf } | { at: AskNode; answer: boolean } {
   let node = root;
   while (!isLeaf(node)) {
      const answer = sets[node.which].has(node.id);
      const next = answer ? node.yes : node.no;
      if (next === undefined) return { at: node, answer };
      node = next;
   }
   return { leaf: node };
}

/** Whether two walks asked the same questions, in order, with the same answers. */
function sameQuestions(
   a: QuestionLog["asked"],
   b: QuestionLog["asked"],
): boolean {
   return (
      a.length === b.length &&
      a.every(
         (q, i) =>
            q.which === b[i].which &&
            q.id === b[i].id &&
            q.answer === b[i].answer,
      )
   );
}

/** Whether `set` holds none of `ids`. */
function holdsNone(
   set: ReadonlySet<string>,
   ids: ReadonlySet<string>,
): boolean {
   const [small, large] = set.size <= ids.size ? [set, ids] : [ids, set];
   for (const id of small) if (large.has(id)) return false;
   return true;
}

/** A chain of `asked[from…]`'s questions ending in `leaf`. */
function chain(
   asked: QuestionLog["asked"],
   from: number,
   leaf: Leaf,
): TreeNode {
   let node: TreeNode = leaf;
   for (let i = asked.length - 1; i >= from; i--) {
      const { which, id, answer } = asked[i];
      node = answer ? { which, id, yes: node } : { which, id, no: node };
   }
   return node;
}

/**
 * Add a walk's questions and reads under `root`, or return false when they
 * leave the tree: a node asking another question than the walk did next, a
 * leaf where the walk asked more, or the walk ending on a question. A walk
 * that is a pure function of the model and its answers can do none of
 * these.
 */
function insert(
   root: TreeNode,
   asked: QuestionLog["asked"],
   leaf: Leaf,
): boolean {
   let node = root;
   for (let i = 0; i < asked.length; i++) {
      if (isLeaf(node)) return false;
      const { which, id, answer } = asked[i];
      if (node.which !== which || node.id !== id) return false;
      const next = answer ? node.yes : node.no;
      if (next === undefined) {
         const rest = chain(asked, i + 1, leaf);
         if (answer) node.yes = rest;
         else node.no = rest;
         return true;
      }
      node = next;
   }
   // Every question was already in the tree: the descent that sent this
   // pair to a walk would have reached the same place.
   return false;
}

const RECORDED_SCOPE = versionFact<RecordedScope>("scope");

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

/**
 * A cheap key two reads {@link sameReads} holds equal always share: the
 * sizes of their lists and sets, their flags, each column's path, and each
 * column's stored upstream (what single-table sets most often read
 * differently). Arrays in their order, as `sameReads` compares them; never
 * a set's order.
 */
function fingerprint(r: GateReads | undefined): string {
   if (r === undefined) return "";
   return JSON.stringify([
      r.columns.length,
      r.names.size,
      r.entryPaths.length,
      r.unresolved,
      r.scoped,
      r.gated,
      r.columns,
      r.columnUpstreams,
   ]);
}

/** Counts since the last read; see {@link takeScopeFactWalksForTesting}. */
const walks = { walked: 0, reused: 0, undecided: 0 };

/**
 * Visible for tests: how many gate-read walks recordings took over a bound
 * set, how many pairs a recorded walk answered instead, and how many
 * sources were left unrecorded because a walk was not decided by its
 * answers, since the last call. Do NOT call from production code.
 */
export function takeScopeFactWalksForTesting(): {
   walked: number;
   reused: number;
   undecided: number;
} {
   assertTestSeam("takeScopeFactWalksForTesting");
   const taken = { ...walks };
   walks.walked = 0;
   walks.reused = 0;
   walks.undecided = 0;
   return taken;
}

/** What a recording left out, for its caller to report. */
export interface RecordedScopeFacts {
   /**
    * Sources a walk of which was not decided by its answers: its first
    * walk taken again asked or read otherwise, or a walk asked a question
    * the tree's path did not, or stopped or went on where the path did
    * not. The invariant on `IdMembership` does not hold for them, so
    * nothing is recorded for them, flags included, and read admission
    * walks them live.
    */
   readonly undecided: readonly string[];
   /**
    * Sources whose recording threw, each with its error's code (never its
    * message): unrecorded, so read admission walks them live. This layer
    * logs nothing; the caller logs these.
    */
   readonly failed: readonly {
      readonly source: string;
      readonly code: string;
   }[];
}

/**
 * Record, for `runtime`'s model, every named source's scope facts over the
 * tables `snapshot` binds. Called by each bind commit. A source whose
 * recording throws (IR it cannot read) is left unrecorded, so read
 * admission walks it live; a malformed snapshot throws, for the caller to
 * catch.
 *
 * A source is walked once over no stored set, then each pair of sets
 * descends its tree; a walk is taken only where the descent stops short,
 * and added to the tree. A walk that reads what an earlier one did keeps
 * the earlier one's object. The loop yields to the event loop as it goes:
 * a model with many sources and a snapshot with many bound tables is
 * otherwise one long main-thread task.
 */
export async function recordScopeFacts(
   kept: ModelFacts,
   args: { modelDef: ModelDef; snapshot: Snapshot; lane?: ScopeLane },
): Promise<RecordedScopeFacts> {
   const { modelDef, snapshot, lane } = args;
   const yielder = createEventLoopYielder();
   const flags = new Map<string, SourceFlags>();
   const reads = new Map<string, SourceReads>();
   const undecided: string[] = [];
   const failed: { source: string; code: string }[] = [];
   const empty = new Set<string>();
   // Every pair of sets a lookup is made over: each binding's set, alone
   // and under the lane's re-rooted sources, and the lane's own.
   const pairs: { [W in Which]: ReadonlySet<string> }[] = [];
   for (const b of snapshot.bindings as readonly Binding[]) {
      const set = new Set(b.sourceIDs ?? []);
      for (const rerooted of lane ? [empty, lane.rerooted] : [empty]) {
         pairs.push({ stored: set, rerooted });
      }
   }
   if (lane) pairs.push({ stored: lane.stored, rerooted: lane.rerooted });
   const walk = (
      struct: unknown,
      sets: { [W in Which]: ReadonlySet<string> },
   ) => {
      const log = new QuestionLog(sets);
      const out = gateReadsOfSource(
         struct,
         modelDef,
         log.membership("stored"),
         log.membership("rerooted"),
      );
      return { log, out };
   };
   for (const name of Object.keys(modelDef.contents ?? {})) {
      await yielder.maybeYield();
      // One source that cannot be read leaves only itself unrecorded.
      try {
         const struct = resolveStructRefSource<unknown>(name, modelDef);
         if (struct === undefined) continue;
         flags.set(name, {
            carriesGate: carriesAGate(struct),
            compositeRowFilter: compositeOf(struct, modelDef),
         });
         const first = walk(struct, { stored: empty, rerooted: empty });
         // The same walk again, over the same sets: a walk decided by the
         // model and its answers asks the same questions and reads the
         // same. One whose outside state differs between the two shows
         // here, whatever the bound sets, even where its walks never meet
         // on a question (one bound set), and is dropped before anything is
         // recorded. A yield first, so the replay is its own task.
         await yielder.maybeYield();
         const again = walk(struct, { stored: empty, rerooted: empty });
         if (
            !sameQuestions(first.log.asked, again.log.asked) ||
            !sameReads(first.out, again.out)
         ) {
            flags.delete(name);
            walks.undecided++;
            undecided.push(name);
            continue;
         }
         if (readsNothing(first.out)) {
            reads.set(name, { any: true, reads: first.out });
            continue;
         }
         const root = chain(first.log.asked, 0, { reads: first.out });
         // The IDs the first walk asked about, per set: a pair holding none
         // of them answers each of its questions "no", as the empty sets
         // did, so it ends at the first walk's leaf without a descent (a
         // scoped source over many joins and many unrelated bound tables
         // would otherwise walk the whole path once per pair).
         const firstAsked = {
            stored: new Set<string>(),
            rerooted: new Set<string>(),
         };
         for (const q of first.log.asked) firstAsked[q.which].add(q.id);
         // The source's distinct reads so far, each once, by fingerprint: a
         // new walk's reads are compared only with those that could equal
         // them, so a source whose every walk reads something else costs one
         // fingerprint per walk, not a comparison with each earlier one.
         const distinct = new Map<string, (GateReads | undefined)[]>([
            [fingerprint(first.out), [first.out]],
         ]);
         let decided = true;
         for (const sets of pairs) {
            if (
               holdsNone(sets.stored, firstAsked.stored) &&
               holdsNone(sets.rerooted, firstAsked.rerooted)
            ) {
               walks.reused++;
            } else if ("leaf" in descend(root, sets)) {
               walks.reused++;
            } else {
               walks.walked++;
               const { log, out } = walk(struct, sets);
               // One copy of each distinct read per source.
               const print = fingerprint(out);
               const like = distinct.get(print) ?? [];
               const at = like.findIndex((d) => sameReads(d, out));
               if (at < 0) distinct.set(print, [...like, out]);
               const leaf = { reads: at < 0 ? out : like[at] };
               if (!insert(root, log.asked, leaf)) {
                  decided = false;
                  break;
               }
            }
            await yielder.maybeYield();
         }
         if (decided) {
            reads.set(name, { any: false, root });
         } else {
            flags.delete(name);
            walks.undecided++;
            undecided.push(name);
         }
      } catch (err) {
         flags.delete(name);
         reads.delete(name);
         let code = "Error";
         try {
            code = errorCodeOf(err);
         } catch {
            // An error whose own accessors throw: keep the generic code, so
            // it cannot stop the other sources' recording.
         }
         failed.push({ source: name, code });
      }
   }
   kept.set(RECORDED_SCOPE, {
      snapshot,
      tables: tablesOf(snapshot),
      ...(lane ? { lane } : {}),
      flags,
      reads,
   });
   return { undecided, failed };
}

/** What the last bind commit recorded in `kept`, the model's facts, over `snapshot`. */
export function scopeFactsOf(
   kept: ModelFacts | undefined,
   snapshot: object | undefined,
): RecordedScope | undefined {
   const r = kept?.get(RECORDED_SCOPE);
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
 * sets, or `unrecorded`: the source's tree descended by asking the two sets
 * its own questions, whether or not the bind recorded that pair itself.
 * Asks only the questions on the path it takes.
 */
export function recordedReads(
   facts: RecordedScope,
   name: string,
   stored: ReadonlySet<string>,
   rerooted: ReadonlySet<string>,
): GateReads | undefined | "unrecorded" {
   const source = facts.reads.get(name);
   if (source === undefined) return "unrecorded";
   if (source.any) return source.reads;
   const found = descend(source.root, { stored, rerooted });
   return "leaf" in found ? found.leaf.reads : "unrecorded";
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
