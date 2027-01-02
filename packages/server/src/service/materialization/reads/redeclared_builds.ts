// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a build over a stored table would read a field that means something else in
 * the source it builds (`redeclared_fields.ts`):
 *
 *    #(materialize)
 *    source: s is t extend { dimension: a is k, b is a + 1 }
 *    source: x is s extend { except: a } extend { dimension: a is 100 }
 *    #(materialize)
 *    source: w is x -> { group_by: b }   // over the table of `s`, `b` is as it was there
 *
 * Any read counts, those through a join too: a build that is on the table of `s` takes
 * what it joins from that table as well.
 */

import type { ModelDef } from "@malloydata/malloy";
import { fieldsByName, isRealJoin } from "../../model/ir/fields";
import type { TableDefinition } from "../domain/table_plans";
import { type Found, NotKnown, type Obj, type Scope } from "./access_terms";
import { MemberWalk } from "./record_reads";
import { isSameField, RedeclaredFields } from "./redeclared_fields";

/**
 * Of the fields that the table of `stored` holds, one that a build of `source` over that
 * table would read so. True where that is not known.
 */
export function redeclaredInBuild(
   source: TableDefinition | undefined,
   stored: TableDefinition | undefined,
): string | boolean {
   if (!source?.def || !stored?.def) return true;
   const struct = source.def as Obj;
   const def = stored.def as Obj;
   const { modelDef } = source;
   const held = fieldsByName<Obj>(def);
   const fields = new RedeclaredFields([
      { def, answers: (name) => isColumn(held.get(name)) },
   ]);
   const query = { structRef: struct, pipeline: [] };
   if (!fields.inQuery(query, modelDef)) return false;
   const walk = new BuildWalk(modelDef, held, fields);
   try {
      const entry = { struct };
      walk.source(entry);
      for (const [name, field] of fieldsByName<Obj>(struct)) {
         if (isColumn(field)) walk.field([name], entry);
      }
   } catch (error) {
      if (error instanceof NotKnown || error instanceof RangeError) {
         return walk.found ?? true;
      }
      throw error;
   }
   return walk.found ?? false;
}

/** Whether a table holds `def`: no join, view or measure. */
const isColumn = (def: Obj | undefined): boolean =>
   def !== undefined &&
   !isRealJoin(def) &&
   def.type !== "turtle" &&
   (def.expressionType === undefined || def.expressionType === "scalar");

class BuildWalk extends MemberWalk {
   constructor(
      modelDef: ModelDef,
      private readonly held: ReadonlyMap<string, Obj>,
      private readonly fields: RedeclaredFields,
      /** One for the walk, and for those of the queries that a text of SQL embeds. */
      private readonly read: { field?: string } = {},
   ) {
      const stored = {
         member: () => undefined,
         isColumn: (name: string, def: Obj) =>
            isColumn(def) && isSameField(held.get(name), def),
         isInlined: () => false,
      };
      super(modelDef, stored, true);
   }

   get found(): string | undefined {
      return this.read.field;
   }

   protected override embedded(): MemberWalk {
      return new BuildWalk(this.modelDef, this.held, this.fields, this.read);
   }

   protected override named(name: string, scope: Scope): Found {
      this.take(name, scope);
      return super.named(name, scope);
   }

   protected override join(def: Obj, own: Scope, scope: Scope): void {
      // An aggregate across the join counts the rows of each side by its key.
      for (const side of [own, scope]) {
         const key = side.struct?.primaryKey;
         if (key) this.take(String(key), side);
      }
      super.join(def, own, scope);
   }

   private take(name: string, scope: Scope): void {
      if (this.found !== undefined || !scope.struct) return;
      if (this.fields.has(name, scope.struct)) this.read.field = name;
   }
}
