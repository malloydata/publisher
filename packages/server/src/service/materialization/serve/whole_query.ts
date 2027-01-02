// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which model answers a whole query: the form, which reads the tables that were
 * bound when it was made, or the base model, which reads no stored table. One of
 * them answers all of it.
 *
 * A table that was never built, or that the bind left out, is not in the form: its
 * source reads live there, and the sources beside it read their own tables. A table
 * of the form that is lost or past its bound sends the whole query to the base model,
 * and refuses it where a source of the query must not be answered live, also one
 * whose own table is good: until the rebuild, a 503 to retry.
 *
 * An extract has no part in the choice. Each model reads it from its own copy and never
 * from its origin, so it answers beside a source that reads live, and its own binding
 * refuses a query whose copy cannot be read.
 *
 * Where the manifest that names the tables could not be read, no table is bound: a
 * source that must not be answered live is a 503 to retry, on another server too.
 *
 * A source whose table the form was made without, because its text over that table
 * does not compile, reads live in the form as well. One that must not be answered
 * live is refused for good, with the reason that the form's save states: no retry and
 * no rebuild repairs it.
 *
 * So a source that must not be answered live is not answered by the base model while
 * its table is not good, or while no form reads it. With a good table that a form
 * reads, a query that this table cannot answer is not refused here: the base model
 * answers one whose own text extends the source.
 *
 * A source that must not be answered live and can have no table is refused for good, but
 * for one that refines a stored source: that source's table may answer it, and then
 * only the table, so a query on it that runs live is refused too.
 *
 * Pure, and it throws nothing: the caller holds a refusal back until the access
 * rules and the permit have judged.
 */

import { type Pinned, storedHandle, tableAddress } from "../domain/binding";
import { neverPlanned } from "../domain/never_live";
import type { RefusedCode } from "../domain/resolver";
import type {
   ServedCopyProblemReason,
   UnreadTable,
} from "../domain/source_decline";
import type { RefusedReason } from "../domain/types";

/** A stored table that a query reaches, at the pin. */
export interface ReachedTable {
   /** Absent: no source of the model is known to hold it. */
   sourceName?: string;
   /** Each source that it stores. */
   sourceIDs?: readonly string[];
   /**
    * `lost`: it is bound, and its connection or destination no longer points to
    * where it was built. `absent`: never built, or left out by the bind.
    * `unread`: not bound, as the manifest that may name it could not be read.
    * `uncompiled`: bound, and the form was made without it ({@link reason}).
    */
   state: "good" | "lost" | "expired" | "absent" | "unread" | "uncompiled";
   refuses: boolean;
   /** For one that is refused: why, when it is not `lost`. */
   code?: RefusedCode;
   /** Why it did not compile, as the form's save states it. */
   reason?: ServedCopyProblemReason;
   /** Why the plan holds no table for it, so that no build makes one. */
   unplanned?: RefusedReason;
   /** For one with no table of its own, in the state of the table that it refines: why it has none, or null where a plan left it out. */
   ownRefusal?: RefusedReason | null;
   /** What it is held for, where it may answer live itself. */
   heldFor?: readonly string[];
   /** Whether the form reads its table. */
   inForm: boolean;
}

export type WholeQueryChoice =
   | {
        model: "form" | "base";
        /** The tables that kept the form from answering: the path report names them. */
        because: readonly ReachedTable[];
     }
   | {
        /** The table to rebuild, or, where it is `unread`, to find in the manifest. */
        unavailable: ReachedTable;
     }
   | {
        refused: {
           /** The table's own source, where it is known. */
           sourceName: string | undefined;
           sourceIDs?: readonly string[];
           code: RefusedCode;
           reason?: ServedCopyProblemReason;
           unplanned?: RefusedReason;
           heldFor?: readonly string[];
           /**
            * Its table is good, and no form reads it: there is none (`no_form`), or
            * it could not be read, which the next query tries again (`form_unread`).
            */
           unread?: UnreadTable;
        };
     };

export function chooseForQuery(
   reached: readonly ReachedTable[],
   /** Whether there is a form for the file whose gates are the base model's. */
   hasForm: boolean,
   /** Whether the form is there and could not be read. */
   formUnread = false,
   /** Whether the query would run on the base model. */
   live = false,
): WholeQueryChoice {
   const unavailable = (table: ReachedTable) => ({ unavailable: table });
   const refused = (table: ReachedTable) => {
      const { code = "load-table-unbuilt", reason, unplanned, heldFor } = table;
      return {
         refused: {
            sourceName: table.sourceName,
            ...(table.sourceIDs && { sourceIDs: table.sourceIDs }),
            code,
            ...(reason && { reason }),
            ...(unplanned && { unplanned }),
            ...(heldFor && { heldFor }),
         },
      };
   };
   // One that refines a stored source before that source: the caller is told of the one
   // it queried, never of another with the stored source's definition.
   const inOrder = [
      ...reached.filter(({ ownRefusal }) => ownRefusal !== undefined),
      ...reached.filter(({ ownRefusal }) => ownRefusal === undefined),
   ];
   const blocked = inOrder.filter((t) => t.refuses && t.state !== "good");
   const final =
      blocked.find(({ state }) => state === "uncompiled") ??
      blocked.find(({ unplanned }) => unplanned && neverPlanned(unplanned));
   const lost = blocked.find(({ state }) => state === "lost");
   if (lost && !final) return unavailable(lost);
   // A final refusal before one to retry.
   const first =
      final ?? blocked.find(({ state }) => state !== "unread") ?? blocked[0];
   if (first) {
      return first.state === "unread" ? unavailable(first) : refused(first);
   }
   // Its table is good, and nothing reads it: a rebuild does not repair that.
   const unread = inOrder.find(
      ({ refuses, inForm }) => refuses && !(hasForm && inForm),
   );
   if (unread) {
      const { refused: why } = refused({
         ...unread,
         code: "load-table-withdrawn",
      });
      return {
         refused: { ...why, unread: formUnread ? "form_unread" : "no_form" },
      };
   }
   // The table that it refines is good, and does not answer this query.
   const own =
      live && reached.find(({ ownRefusal }) => ownRefusal !== undefined);
   if (own) {
      return refused({
         sourceName: own.sourceName,
         sourceIDs: own.sourceIDs,
         state: "absent",
         refuses: true,
         unplanned: own.ownRefusal ?? undefined,
         heldFor: own.heldFor,
         inForm: false,
      });
   }
   const because = reached.filter((t) => t.inForm && t.state !== "good");
   const [cause] = because;
   if (cause && reached.some(({ refuses }) => refuses))
      return unavailable(cause);
   const form =
      hasForm && because.length === 0 && reached.some((t) => t.inForm);
   return { model: form ? "form" : "base", because };
}

/** The stored tables of the sources `reached`, as `pinned` holds them. */
export function storedTablesReached(
   pinned: Pinned,
   reached: ReadonlySet<string>,
   {
      leftOut,
      notFound,
   }: {
      /** The addresses that the form was made without, with why they did not compile. */
      leftOut: ReadonlyMap<string, ServedCopyProblemReason>;
      /** Those that no source of the file was found to read. */
      notFound: ReadonlySet<string>;
   },
): ReachedTable[] {
   const { snapshot, store } = pinned;
   const out: ReachedTable[] = [];
   for (const h of snapshot.handles.values()) {
      if (h.kind !== "stored") continue;
      const ids = [
         ...h.bindings.flatMap(({ sourceIDs }) => sourceIDs ?? []),
         ...(h.refusing?.sourceIDs ?? []),
      ];
      if (!ids.some((id) => reached.has(id))) continue;
      const resolved = store.resolve(h.address);
      const at = tableAddress(snapshot, h.address);
      const { bindings, entries } = snapshot.handles.get(storedHandle(at)) ?? h;
      const bound = bindings.length > 0 || entries.length > 0;
      const refusal = store.refusalAt(h.address);
      const reason = bound ? leftOut.get(at) : undefined;
      out.push({
         sourceName: h.refusing?.sourceName ?? h.bindings[0]?.sourceName,
         sourceIDs: ids,
         state: !bound
            ? store.unread(h.address)
               ? "unread"
               : "absent"
            : reason
              ? "uncompiled"
              : store.lost(h.address)
                ? "lost"
                : resolved.state === "bind"
                  ? "good"
                  : "expired",
         refuses: refusal !== undefined,
         ...(reason
            ? { code: "load-table-withdrawn", reason }
            : refusal && {
                 code: refusal.code,
                 ...(refusal.unplanned && { unplanned: refusal.unplanned }),
              }),
         ...(at !== h.address && { ownRefusal: h.refusing?.unplanned ?? null }),
         ...(h.refusing?.heldFor && { heldFor: h.refusing.heldFor }),
         inForm: bindings.length > 0 && !leftOut.has(at) && !notFound.has(at),
      });
   }
   return out;
}
