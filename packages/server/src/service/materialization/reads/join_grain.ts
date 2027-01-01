// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a query sums a stored column once per row of a join.
 *
 * Where a dimension reads fields of one join, Malloy takes `<dimension>.sum()` and
 * `.avg()` at the grain of that join: each joined row counts once, however many rows
 * of the source it matches.
 *
 *    source: s is facts extend { join_one: acc with k  dimension: own is acc.v }
 *    run: s -> { aggregate: z is own.sum() }   // the same as acc.v.sum()
 *
 * A table that holds `own` as a column no longer says so, and its sum counts each row
 * of the source. Only the author's compile has the grain (`structPath`), so it is read
 * there and never from the compile over the table. `sum(own)`, which is at the grain of
 * the source, `min`, `max` and a distinct count are the same from both.
 */

import type { ModelDef, SourceDef } from "@malloydata/malloy";
import { fieldsByName, isRealJoin } from "../../model/ir/fields";
import type { PreparedQueryView } from "../../model/ir/prepared_query";
import { type Obj, NotKnown, nodesIn, type Scope } from "./access_terms";
import { MemberWalk, type StoredMembers } from "./record_reads";
import { isSameField } from "./redeclared_fields";

/** Whether `view` has such a sum over a column of `stored`. What is not known counts as one. */
export function sumsStoredByJoin(
   { query, modelDef }: Pick<PreparedQueryView, "query" | "modelDef">,
   stored: StoredMembers,
): boolean {
   if (!query || !modelDef) return true;
   const walk = new GrainWalk(modelDef, stored);
   try {
      walk.query(query);
   } catch (error) {
      if (error instanceof NotKnown || error instanceof RangeError) return true;
      throw error;
   }
   return walk.found.any;
}

/**
 * Of the computed fields of `stored`, one that `source` has such a sum of in what its own
 * table would hold, so that a build over the table of `stored` would save another number.
 * True where that is not known.
 */
export function storedSumByJoin(
   source: SourceDef,
   modelDef: ModelDef,
   stored: SourceDef,
): string | boolean {
   const held = fieldsByName<Obj>(stored as unknown as Obj);
   const walk = new GrainWalk(modelDef, {
      member: () => undefined,
      isColumn: (name, def) =>
         !isMeasure(def) && isSameField(held.get(name), def),
      isInlined: () => false,
   });
   const struct = source as unknown as Obj;
   const entry = { struct };
   try {
      walk.source(entry);
      for (const [name, def] of fieldsByName<Obj>(struct)) {
         if (isRealJoin(def) || def.type === "turtle") continue;
         if (isMeasure(def)) continue;
         walk.field([name], entry);
      }
   } catch (error) {
      if (error instanceof NotKnown || error instanceof RangeError) return true;
      throw error;
   }
   return walk.found.field ?? walk.found.any;
}

/** Whether `def` is computed over many rows, so that no table holds it as a column. */
const isMeasure = ({ expressionType }: Obj): boolean =>
   expressionType !== undefined && expressionType !== "scalar";

const AT_A_GRAIN = new Set(["sum", "avg"]);

class GrainWalk extends MemberWalk {
   constructor(
      modelDef: ConstructorParameters<typeof MemberWalk>[0],
      stored: StoredMembers,
      /** One for the walk, and for those of the queries that a text of SQL embeds. */
      readonly found: { any: boolean; field?: string } = { any: false },
   ) {
      super(modelDef, stored, true);
   }

   protected override embedded(): GrainWalk {
      return new GrainWalk(this.modelDef, this.stored, this.found);
   }

   override condition(e: unknown, scope: Scope): void {
      for (const node of nodesIn(e)) {
         if (node.node === "aggregate" && AT_A_GRAIN.has(String(node.function)))
            this.aggregate(node, scope);
      }
      super.condition(e, scope);
   }

   private aggregate({ structPath, e }: Obj, scope: Scope): void {
      const grain = (structPath ?? []) as string[];
      if (grain.length === 0) return;
      const isThrough = (path: readonly string[]) =>
         grain.every((name, i) => path[i] === name);
      const field = nodesIn(e).find(
         ({ node, path }) =>
            node === "field" &&
            !isThrough(path as string[]) &&
            this.readsColumn(path as string[], scope),
      );
      if (!field) return;
      this.found.any = true;
      this.found.field ??= (field.path as string[]).join(".");
   }

   /** Whether the field at `path` is a computed column of a table, or reads one. */
   private readsColumn(path: string[], scope: Scope): boolean {
      const { def, scope: own } = this.find(path, scope);
      if (!def.e) return false;
      return (
         this.stored.isColumn(path[path.length - 1], def, own.struct) ||
         nodesIn(def.e).some(
            (node) =>
               node.node === "field" &&
               this.readsColumn(node.path as string[], own),
         )
      );
   }
}
