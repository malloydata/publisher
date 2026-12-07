// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A call of a view or named query target (`run: q`, `run: s -> v`, either
 * refined) is answered from its copy through its re-root's projection stage
 * (extract_scan.ts, `rerootMarker`), which reads the copy's columns with
 * `select:`. Malloy derives each output's result metadata from that stage:
 * no output is a measure (live marks an aggregate `#(malloy) calculation`),
 * and each drill expression names the copy's column, not the target's own
 * (live's names its view: `path = [by_region]`). A client's drill builds its
 * rows from that metadata, so it would resolve against the wrong fields.
 *
 * Before the result is wrapped, a call's answer takes the drill metadata
 * live gives it, the rows untouched: each output's result metadata, the
 * root's (the filters a drill applies, the target's own `where:` among
 * them, and whether it is drillable), and the source a drill runs on. A
 * view call's is the caller's own call compiled, never run, over the served
 * model (where its source and view are live), refinement and all; a named
 * query's is read when its re-root is written. When any of it cannot be
 * given (it was not read, the call outputs something the target does not,
 * or a named query's call adds its own filters), the answer is marked not
 * drillable, so a client offers no rows behind a value rather than wrong
 * ones. The re-root's marker filter is never shown as a drill filter.
 *
 * A refinement that aggregates the copy (`q + { aggregate: c is count() }`)
 * does not compile on the projection stage, and is refused
 * (`EXTRACT_REFINEMENT_REFUSED`), so live's metadata is never put on rows
 * live would not give.
 */

import type {
   ModelMaterializer,
   PreparedResult,
   Result,
} from "@malloydata/malloy";
import { markedTarget, type ExtractQueryTarget } from "./extract_query_checks";

/** A result struct, as much of Malloy's internal definition as this reads. */
interface ResultStruct {
   fields?: { name: string; resultMetadata?: unknown }[];
   resultMetadata?: {
      filterList?: unknown[];
      drillable?: boolean;
      limit?: unknown;
      orderBy?: unknown;
   };
}

/** A compiled query's result, as much of Malloy's internal definition as this reads. */
interface Compiled {
   structs?: ResultStruct[];
   sourceExplore?: string;
   sourceArguments?: unknown;
}

/**
 * What a client's drill reads of a call's answer as live gives it: each
 * output's result metadata, by name, the root's (its filters, whether it is
 * drillable), and the source a drill runs on.
 */
export interface LiveCall {
   outputs: ReadonlyMap<string, unknown>;
   root: ResultStruct["resultMetadata"];
   sourceExplore?: string;
   sourceArguments?: unknown;
}

/** `prepared`'s drill metadata, as {@link LiveCall} reads it. */
export function liveCallOf(prepared: PreparedResult): LiveCall | undefined {
   const inner = (prepared as unknown as { inner?: Compiled }).inner;
   const root = inner?.structs?.[inner.structs.length - 1];
   if (!inner || !root?.resultMetadata) return undefined;
   return structuredClone({
      outputs: new Map(
         (root.fields ?? []).map((f) => [f.name, f.resultMetadata]),
      ),
      root: root.resultMetadata,
      ...(inner.sourceExplore !== undefined
         ? { sourceExplore: inner.sourceExplore }
         : {}),
      ...(inner.sourceArguments !== undefined
         ? { sourceArguments: inner.sourceArguments }
         : {}),
   });
}

/**
 * The drill metadata of a caller's call of a view target, `text`, as live
 * gives it: the call compiled, never run, over `model`, in restricted mode
 * as the query route compiles caller text (no `import`, no raw table or
 * `.sql()` read, nothing a caller may not reach). Always resolves:
 * undefined when it does not compile, or cannot be read.
 */
export async function compiledLiveCall(
   model: Pick<ModelMaterializer, "loadRestrictedQuery">,
   text: string,
): Promise<LiveCall | undefined> {
   try {
      return liveCallOf(
         await model.loadRestrictedQuery(text).getPreparedResult(),
      );
   } catch {
      return undefined;
   }
}

/**
 * {@link compiledLiveCall}'s answers for one served model, by call text: at
 * most {@link LIVE_CALLS_KEPT}, the oldest dropped first, and none for a
 * text past {@link LIVE_CALL_TEXT_MAX} characters or one that gave nothing
 * (which may have been a passing failure), each compiled again when next
 * asked.
 */
export class LiveCallCache {
   private readonly calls = new Map<string, Promise<LiveCall | undefined>>();

   get(
      text: string,
      compile: () => Promise<LiveCall | undefined>,
   ): Promise<LiveCall | undefined> {
      const found = this.calls.get(text);
      if (found) return found;
      const call = compile();
      if (text.length > LIVE_CALL_TEXT_MAX) return call;
      if (this.calls.size >= LIVE_CALLS_KEPT) {
         this.calls.delete(this.calls.keys().next().value!);
      }
      this.calls.set(text, call);
      void call.then((c) => {
         if (c === undefined && this.calls.get(text) === call) {
            this.calls.delete(text);
         }
      });
      return call;
   }

   /** How many calls it holds. */
   get size(): number {
      return this.calls.size;
   }
}

/** How many view calls' drill metadata a served model keeps. */
export const LIVE_CALLS_KEPT = 256;

/** The longest call text whose drill metadata is kept. */
export const LIVE_CALL_TEXT_MAX = 4096;

/**
 * `result` given live's drill metadata when its final stage is a call of
 * one of `targets`; nothing for any other result. `viewCall` is a view
 * call's own, compiled from the caller's text.
 */
export function restoreTargetOutputMetadata(
   result: Result,
   targets: readonly ExtractQueryTarget[],
   viewCall?: LiveCall,
): void {
   const inner = (result as unknown as { _queryResult?: Compiled })
      ._queryResult;
   const root = inner?.structs?.[inner.structs.length - 1];
   const meta = root?.resultMetadata;
   const filters = meta?.filterList ?? [];
   const marked = [
      ...new Set(
         filters.map(markedTarget).filter((t): t is string => t !== undefined),
      ),
   ];
   if (!inner || !root || !meta || marked.length === 0) return;
   const refinement = filters.filter((f) => markedTarget(f) === undefined);
   const target =
      marked.length === 1
         ? targets.find((t) => t.declaredBy.target.toLowerCase() === marked[0])
         : undefined;
   const live =
      target?.kind === "view"
         ? viewCall
         : target?.kind === "query"
           ? target.liveCall
           : undefined;
   const fields = root.fields ?? [];
   if (!live || !fields.every((f) => live.outputs.get(f.name) !== undefined)) {
      root.resultMetadata = {
         ...meta,
         filterList: refinement,
         drillable: false,
      };
      return;
   }
   for (const field of fields) {
      field.resultMetadata = structuredClone(live.outputs.get(field.name));
   }
   // A view call's root is live's for the call as written, refinement and
   // all. A named query's was read without the caller's refinement: its
   // own filters stand only when the call adds none, and its limit and
   // ordering are the call's.
   if (target?.kind === "query" && refinement.length > 0) {
      root.resultMetadata = {
         ...meta,
         filterList: refinement,
         drillable: false,
      };
      return;
   }
   root.resultMetadata = {
      ...structuredClone(live.root),
      ...(target?.kind === "query"
         ? { limit: meta.limit, orderBy: meta.orderBy }
         : {}),
   };
   inner.sourceExplore = live.sourceExplore;
   inner.sourceArguments = structuredClone(live.sourceArguments);
}
