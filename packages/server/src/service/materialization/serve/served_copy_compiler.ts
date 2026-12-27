// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Served copy compile passes: the shapes a served copy's compile reads and
 * the steps down each re-root's ladder when the copy does not compile or a
 * re-root loses what the author's source has (inlined joins kept, a left-out
 * column's source left as written, pair tables dropped, the bind guard), and
 * the problems those leave. Driven by `ServedCopyServe.compile`
 * (served_copy_serve.ts); the load worker's side is
 * service/package/load/served_copy_compile.ts.
 */

import { proveReroot } from "../../governance/filter_binding_guard";
import type { GraftRuntime } from "../../governance/gate_classification";
import { joinedDefinitionOf } from "../../model/ir/source_graph";
import type { Binding } from "../domain/binding";
import { givenReadingFilterTerms } from "../plan/persist_dynamic_terms";
import { SourceMap } from "../text/source_map";
import { buildServedCopy } from "./served_copy";
import { failingReroots, rerootKey } from "./served_copy_containment";
import type { AuthorReroot } from "./served_copy_columns";
import type { Compiled, ServedCopyProblem } from "./served_copy_types";
import type { ModelMaterializer } from "@malloydata/malloy";

/** A served copy's text, as {@link buildServedCopy} writes it. */
export type ServedCopyText = ReturnType<typeof buildServedCopy>;

/** A pass's copy, read into a runtime. */
export type CopyLoad = (files: ReadonlyMap<string, string>) => Promise<{
   materializer: ModelMaterializer;
   def: unknown;
   runtime: GraftRuntime;
}>;

/** A pass's copy, loaded: what the bind guard and the compile read. */
export interface LoadedCopy {
   materializer: ModelMaterializer;
   servedDef: unknown;
   servedRuntime: GraftRuntime;
}

/**
 * The author sources a compiled copy reads from a stored table: each one
 * still re-rooted past the passes, and each extension left as written whose
 * base is one of those (by its chain, or the base name its text declares).
 * An extension whose base a pass dropped reads that base as written.
 */
export function rerootedSourceIDsOf(
   candidates: readonly { reroot: { sourceID: string; sourceName: string } }[],
   throughBase: NonNullable<Compiled["throughBase"]>,
): ReadonlySet<string> {
   const ids = new Set(candidates.map((c) => c.reroot.sourceID));
   const names = new Set(candidates.map((c) => c.reroot.sourceName));
   const kept = throughBase.filter(
      (t) =>
         t.chain.some((id) => ids.has(id)) ||
         (t.baseName !== undefined && names.has(t.baseName)),
   );
   return new Set([...ids, ...kept.map((t) => t.sourceID)]);
}

/** What a compiled copy is built from, past its last pass. */
export interface BuiltCopy extends LoadedCopy {
   key: string;
   generation: number;
   over: readonly Binding[];
   lane: number;
   modelDef: unknown;
   servedMap: SourceMap;
   rerooted: Binding[];
   throughBase: NonNullable<Compiled["throughBase"]>[number][];
}

/**
 * The served copy compile's passes: the sources still re-rooted, and what
 * each step down their ladders has to report once the copy compiles.
 */
export interface CopyPassState {
   /** The pin's time, in ms: what a remembered failure is held against. */
   asOf: number;
   candidates: { binding: Binding; reroot: AuthorReroot }[];
   /** An extension table's re-root, to its fallback without kept blocks. */
   withoutKept: Map<
      { binding: Binding; reroot: AuthorReroot },
      { binding: Binding; reroot: AuthorReroot } | undefined
   >;
   /**
    * Inlined joins kept as written because the copy did not compile with
    * their records (see keepInlinedJoins, below), and pair tables dropped
    * because it did not compile with them: each reported only once it
    * compiles without them (when it still does not, they were not the
    * cause).
    */
   inlinedKept: ServedCopyProblem[];
   pairsDropped: ServedCopyProblem[];
   problems: ServedCopyProblem[];
}

/**
 * The record that replaces an inlined join is the one text the
 * served copy writes over a join's place; when the copy does not
 * compile with it (the source's own text reads the join in a way
 * the record cannot answer), compile again with every inlined join
 * kept as written, which reads the joined source through the join.
 * Each join kept is reported once the copy compiles without the
 * records: when it still does not, they were not the cause.
 */
export function keepInlinedJoins(
   state: CopyPassState,
   error: unknown,
): boolean {
   if (!state.candidates.some((c) => c.reroot.inlinedJoins)) return false;
   const detail = error instanceof Error ? error.message : String(error);
   // Added to, not replaced: a join containment already kept as
   // written for its own source (see `contain`) stays reported.
   const reported = new Set(
      state.inlinedKept.map((p) => `${p.sourceName}\u0000${p.join}`),
   );
   state.inlinedKept = [
      ...state.inlinedKept,
      ...state.candidates.flatMap((c) =>
         (c.reroot.inlinedJoins ?? [])
            .filter(
               (j) => !reported.has(`${c.reroot.sourceName}\u0000${j.join}`),
            )
            .map((j) => ({
               sourceName: c.reroot.sourceName,
               reason: "inline_join_kept" as const,
               join: j.join,
               detail,
            })),
      ),
   ];
   state.candidates = state.candidates.map((c) => {
      if (!c.reroot.inlinedJoins) return c;
      const { inlinedJoins: _kept, ...reroot } = c.reroot;
      return { ...c, reroot };
   });
   return true;
}

/**
 * A column left out of its source's `type:` (a v1 column no cast
 * makes faithful; a big-integer column no native cast reads
 * exactly). When the model's own text names it
 * (a dimension or measure over it, an extension's dimension), the
 * copy cannot compile with it gone: that source is left as written
 * and answers live, and every other source keeps its table.
 */
export function withoutLeftOutColumn(
   state: CopyPassState,
   copy: ServedCopyText,
   error: unknown,
): boolean {
   const { withoutKept, problems } = state;
   const message = error instanceof Error ? error.message : String(error);
   // A path through a record left out (`ecom.qty`) names the record too.
   const named = new Set(
      [
         ...message.matchAll(
            /'([^']+)' is not defined|Reference to undefined (?:value|object) `?([^`\s]+)/g,
         ),
      ].flatMap((m) => {
         const name = m[1] ?? m[2];
         return [name, name.split(".")[0]];
      }),
   );
   if (named.size === 0) return false;
   const naming = state.candidates.filter((c) =>
      (c.reroot.columnsLeftOut ?? []).some((n) => named.has(n)),
   );
   if (naming.length === 0) return false;
   // The re-root the failure is placed in, when it is one of them:
   // another source that leaves out a column of the same name keeps
   // its table. A failure placed elsewhere (an extension left as
   // written) costs every source that leaves the name out.
   const traced = new Set(
      failingReroots(error, copy.files, copy.spans).map((f) =>
         rerootKey(f.url, f.sourceName),
      ),
   );
   const placed = naming.filter((c) =>
      traced.has(rerootKey(c.reroot.url, c.reroot.sourceName)),
   );
   const failing = placed.length > 0 ? placed : naming;
   for (const c of failing) {
      // The left-out columns the model's text reads, each with why.
      const read = (c.reroot.columnsLeftOut ?? []).filter((n) => named.has(n));
      problems.push({
         sourceName: c.reroot.sourceName,
         sourceID: c.reroot.sourceID,
         reason: "column_types",
         ...(read.length > 0
            ? {
                 detail: read
                    .map((n) => c.reroot.leftOutWhy?.get(n))
                    .filter((w): w is string => w !== undefined)
                    .join("; "),
              }
            : {}),
      });
      withoutKept.delete(c);
   }
   state.candidates = state.candidates.filter((c) => !failing.includes(c));
   return true;
}

/**
 * A pair table's served source drops what its record cannot carry
 * (the joined source's measures and views): author text that reads
 * one through the join does not compile there. When the copy does
 * not compile, try again without the pair tables first, so the
 * model's other tables still serve.
 */
export function withoutPairs(state: CopyPassState, detail: string): boolean {
   const pairs = state.candidates.filter((c) => c.reroot.pair);
   if (pairs.length === 0) return false;
   state.pairsDropped = pairs.map((c) => ({
      sourceName: c.reroot.sourceName,
      reason: "pair_not_compiled" as const,
      detail,
   }));
   state.candidates = state.candidates.filter((c) => !c.reroot.pair);
   return true;
}

/**
 * The bind guard (`proveReroot`): a re-rooted source keeps every
 * field the author's has, each exactly as hidden, and applies
 * every filter the author's applies at read. One that does not is
 * left as written, and the copy compiled again. A field it inherited
 * from a base the re-root replaced (a measure, a view, a join
 * declared on the base) is not in its own text, so it is lost. A given-
 * reading `where:` term the re-root dropped would answer every
 * caller with every caller's rows. A source the served compile holds
 * only as a join is read from that join; one that applies a
 * `where:` is left as written too, since the governor proves a
 * joined source's filters against its declaring file's live compile,
 * whose text the re-root changed.
 *
 * Returns whether a source was left as written, so the copy compiles again.
 */
export function rerootsLosing(
   state: CopyPassState,
   copy: ServedCopyText,
   map: SourceMap,
   servedMap: SourceMap,
   /** The named sources built on each ancestor, by sourceID ({@link ServedCopyServe.ancestorReach}). */
   builtOn: ReadonlyMap<string, readonly string[]>,
): boolean {
   const { withoutKept, problems } = state;
   // The named sources a caller here reads a re-rooted source through, when
   // the served compile holds no definition of it to prove on its own: a
   // declared ancestor this model holds no node for, or an unnamed one it
   // holds only as the base of a source it names (an import of an import).
   // The re-root makes a query-shaped source table-backed, and Malloy records
   // no edge for an extension of a table-backed source, so the served
   // compile no longer reaches it from what this model names.
   const descendantsOf = (
      c: (typeof state.candidates)[number],
   ): readonly string[] | undefined => {
      if (c.reroot.declaredAncestor) return c.reroot.declaredAncestor;
      const id = c.reroot.sourceID;
      if (
         map.node(id)?.name !== undefined ||
         servedMap.node(id) !== undefined ||
         servedDefOf(servedMap, id) !== undefined
      ) {
         return undefined;
      }
      const named = builtOn.get(id);
      return named && named.length > 0 ? named : undefined;
   };
   const keptAsWritten = (c: (typeof state.candidates)[number]) =>
      (copy.spans.get(c.reroot.url) ?? []).find(
         (s) => s.sourceName === c.reroot.sourceName,
      )?.termsKeptAsWritten ?? [];
   const lossOf = (c: (typeof state.candidates)[number]) => {
      const excused = new Set(c.reroot.columnsLeftOut ?? []);
      // A source the served compile holds no definition of ({@link
      // descendantsOf}): what a caller here reads of it is what the named
      // sources built on it read, so each of them is proven instead.
      const descendants = descendantsOf(c);
      if (descendants) {
         if (descendants.length === 0) return "fields" as const;
         for (const d of descendants) {
            const loss = proveReroot({
               author: map.node(d)?.def,
               served: servedDefOf(servedMap, d),
               servedHasOwnNode: hasOwnNode(servedMap, d),
               excused,
               termsKeptAsWritten: keptAsWritten(c),
               givenTerms: givenReadingFilterTerms,
            });
            if (loss !== undefined) return loss;
         }
         return undefined;
      }
      return proveReroot({
         author: c.reroot.authorDef,
         served: servedDefOf(servedMap, c.reroot.sourceID),
         servedHasOwnNode: hasOwnNode(servedMap, c.reroot.sourceID),
         excused,
         termsKeptAsWritten: keptAsWritten(c),
         givenTerms: givenReadingFilterTerms,
      });
   };
   // A source this model does not name (only a join reaches it, an import
   // of an import) that the served compile holds nowhere: nothing in this
   // model reads it, so its re-root is moot. Left as written, with no warning of its own: it loses nothing
   // a caller can read here.
   const unreached = state.candidates.filter(
      (c) =>
         descendantsOf(c) === undefined &&
         map.node(c.reroot.sourceID)?.name === undefined &&
         servedMap.node(c.reroot.sourceID) === undefined &&
         servedDefOf(servedMap, c.reroot.sourceID) === undefined,
   );
   if (unreached.length > 0) {
      for (const c of unreached) withoutKept.delete(c);
      state.candidates = state.candidates.filter((c) => !unreached.includes(c));
      return true;
   }
   const losses = new Map(state.candidates.map((c) => [c, lossOf(c)]));
   const lost = state.candidates.filter((c) => {
      const loss = losses.get(c);
      return loss === "fields" || loss === "access";
   });
   const unscoped = state.candidates.filter((c) => {
      const loss = losses.get(c);
      return (
         loss === "given_terms" ||
         loss === "terms_as_written" ||
         loss === "filtered_join"
      );
   });
   for (const c of [...lost, ...unscoped]) withoutKept.delete(c);
   if (lost.length > 0 || unscoped.length > 0) {
      for (const c of lost) {
         problems.push({
            sourceName: c.reroot.sourceName,
            sourceID: c.reroot.sourceID,
            reason: "fields_not_carried",
         });
      }
      for (const c of unscoped) {
         problems.push({
            sourceName: c.reroot.sourceName,
            sourceID: c.reroot.sourceID,
            reason: "read_terms_not_kept",
         });
      }
      state.candidates = state.candidates.filter(
         (c) => !lost.includes(c) && !unscoped.includes(c),
      );
      return true;
   }
   return false;
}

/**
 * A declaration's definition in the served copy's compile: its node, or, for
 * a source this model reaches only as a join (an index that imports the file
 * joining it, not the file declaring it), the joined definition a join
 * holds, which carries the declaration's fields and filters. Undefined when
 * neither has it, which the guards read as everything lost.
 */
function servedDefOf(map: SourceMap, sourceID: string): unknown {
   const node = map.node(sourceID);
   if (hasOwnNode(map, sourceID)) return node?.def;
   for (const n of map.nodes()) {
      const join = joinedDefinitionOf(n.def, sourceID);
      if (join !== undefined) return join;
   }
   return node?.def;
}

/** Whether the compile holds `sourceID` as a node with fields of its own. */
function hasOwnNode(map: SourceMap, sourceID: string): boolean {
   return Array.isArray(map.node(sourceID)?.def.fields);
}

/**
 * The problems the text re-root's refusals leave, each keyed by the refused
 * re-root's sourceID, as every other problem of one source is (the dry run
 * reads it by that). A source declared by refinement stays as written by
 * design; one that reads a re-rooted base by name is served through it, so
 * there is nothing to warn of. Any other is left as written with its table
 * unread, and says so (`refinement_left_as_written`).
 */
export function refusalProblems(
   refused: ReturnType<typeof buildServedCopy>["refused"],
   candidates: readonly { reroot: AuthorReroot }[],
   throughBase: NonNullable<Compiled["throughBase"]>,
): ServedCopyProblem[] {
   return refused.flatMap((r): ServedCopyProblem[] => {
      const sourceID = candidates.find(
         (c) => c.reroot.url === r.url && c.reroot.sourceName === r.sourceName,
      )?.reroot.sourceID;
      if (
         r.reason === "not_query_shaped" &&
         throughBase.some((t) => t.sourceID === sourceID)
      ) {
         return [];
      }
      return [
         {
            sourceName: r.sourceName,
            ...(sourceID ? { sourceID } : {}),
            reason:
               r.reason === "not_query_shaped"
                  ? "refinement_left_as_written"
                  : r.reason,
            ...(r.hiddenUnstored ? { hiddenUnstored: r.hiddenUnstored } : {}),
         },
      ];
   });
}

/**
 * Each source left as written to read a re-rooted base by name
 * (`throughBase`, decided before the passes) whose base a later pass dropped
 * (`fields_not_carried`, a refusal, the ladder), and that has no problem of
 * its own: it reads that base as written too, so its table is unread, and
 * it says so (`refinement_left_as_written`), as one that never read a
 * re-rooted base does.
 */
export function baseDroppedProblems(
   throughBase: NonNullable<Compiled["throughBase"]>,
   candidates: readonly { reroot: AuthorReroot }[],
   problems: readonly ServedCopyProblem[],
): ServedCopyProblem[] {
   const ids = new Set(candidates.map((c) => c.reroot.sourceID));
   const names = new Set(candidates.map((c) => c.reroot.sourceName));
   return throughBase
      .filter(
         (t) =>
            !t.chain.some((id) => ids.has(id)) &&
            !(t.baseName !== undefined && names.has(t.baseName)) &&
            !ids.has(t.sourceID) &&
            !problems.some((p) => p.sourceID === t.sourceID),
      )
      .map((t) => ({
         sourceName: t.sourceName,
         sourceID: t.sourceID,
         reason: "refinement_left_as_written" as const,
      }));
}
