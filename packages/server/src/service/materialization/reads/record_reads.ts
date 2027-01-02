// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a condition of a query reads a member of an inlined join's record that
 * the record does not give exactly.
 *
 * A stored table answers an inlined join's fields from a record. Whether a member is
 * exact there is for the caller to say, by the member's stored type and never by a
 * value.
 *
 * A condition is a gate, a `where:`, a `having:`, the filter of a measure, the `on:` of
 * a join that the query uses, or an expression that reads a given, at any depth. What
 * is not known counts as not exact.
 *
 * The same walk finds a field that a table answers and that means something else where
 * the query reads it: one over a name that is declared again there.
 */

import {
   type PreparedQueryView,
   resolveStructRefSource,
} from "../../model/ir/prepared_query";
import {
   AccessTermWalk,
   type Found,
   listOf,
   NotKnown,
   nodesIn,
   outputName,
   type Obj,
   type Scope,
} from "./access_terms";
import { entryPointGateExprs, gatePaths } from "./gate_reads";

/** What the tables that an answer reads hold, as the walk asks. */
export interface StoredMembers {
   /**
    * The member `name`, defined by `def` in the join `struct` at `joins`, which may begin
    * at a source above the stored one. Undefined: no table holds it.
    */
   member(
      joins: readonly string[],
      name: string,
      def: Obj,
      struct: Obj | undefined,
   ): "exact" | "inexact" | undefined;
   /** Whether `def`, a field of `struct` named `name`, is a column of that source's own table. */
   isColumn(name: string, def: Obj, struct: Obj | undefined): boolean;
   /** Whether the join `def` at `path` is answered from its record. */
   isInlined(path: readonly string[], def: Obj): boolean;
}

/** Which conditions read a member that is not exact. */
export interface InexactReads {
   /** A gate on the query's source. */
   readonly gate: boolean;
   /** A condition of the source, or of what it joins. */
   readonly scope: boolean;
   /** A condition of the query itself. */
   readonly query: boolean;
   /** Anything that the query reads, where that is asked. */
   readonly output: boolean;
   /** Anything that the query or a gate reads is a stored field over a name that is declared again. */
   readonly redeclared: boolean;
   /** A stored column is summed once per row of a join (`join_grain.ts`). */
   readonly byJoin?: boolean;
}

/** The stored fields that read a name which is declared again. */
interface RedeclaredNames {
   has(name: string, struct: Obj): boolean;
}

/**
 * {@link InexactReads} of `view`. `asksOutput`: whether it matters what the query reads
 * outside a condition. `redeclared`: absent where no source of the query has such a field.
 */
export function inexactMemberReads(
   { query, structRef, modelDef }: PreparedQueryView,
   stored: StoredMembers,
   asksOutput: boolean,
   redeclared?: RedeclaredNames,
): InexactReads {
   if (!query || !modelDef) {
      return {
         gate: true,
         scope: true,
         query: true,
         output: asksOutput,
         redeclared: redeclared !== undefined,
      };
   }
   const exprs = entryPointGateExprs(
      resolveStructRefSource(structRef as never, modelDef),
      modelDef,
   );
   const gates = exprs && gatePaths(exprs);
   let isRedeclared = redeclared !== undefined && (!gates || gates.unresolved);
   const reads = (
      take: (walk: MemberWalk, entry: Scope) => void,
      takesOutput = false,
   ): boolean => {
      const walk = new MemberWalk(modelDef, stored, takesOutput, redeclared);
      try {
         take(walk, walk.sourceOf(query));
      } catch (error) {
         if (error instanceof NotKnown || error instanceof RangeError) {
            isRedeclared ||= redeclared !== undefined;
            return true;
         }
         throw error;
      }
      isRedeclared ||= walk.isRedeclared;
      return walk.isInexact;
   };
   const takesAll = asksOutput || redeclared !== undefined;
   const found = {
      gate:
         !gates ||
         gates.unresolved ||
         reads((walk, entry) => {
            for (const path of gates.paths) walk.field(path, entry);
         }),
      scope: reads((walk, entry) => walk.source(entry)),
      query: reads((walk) => walk.query(query)),
      output:
         takesAll && reads((walk) => walk.query(query), true) && asksOutput,
   };
   return { ...found, redeclared: isRedeclared };
}

/** Takes each field that a query reads, as far as `stored` holds it. */
export class MemberWalk extends AccessTermWalk {
   isInexact = false;
   isRedeclared = false;
   private readonly taken = new Map<unknown, Map<unknown, Set<string>>>();

   constructor(
      modelDef: ConstructorParameters<typeof AccessTermWalk>[0],
      protected readonly stored: StoredMembers,
      /** Whether it takes what an output is made of too, and not its conditions alone. */
      private readonly takesOutput: boolean,
      private readonly redeclared?: RedeclaredNames,
   ) {
      // Any given can carry a rule.
      super(modelDef, () => true);
   }

   /** Takes a query that a text of SQL embeds with its outputs: the text can compare them. */
   override source(scope: Scope): void {
      const { selectSegments } = scope.struct!;
      for (const part of listOf(selectSegments)) {
         if (typeof part !== "object") continue;
         const walk = this.embedded();
         if (part.type === "query") walk.query(part);
         else walk.source({ struct: part });
         this.isInexact ||= walk.isInexact;
         this.isRedeclared ||= walk.isRedeclared;
      }
      super.source(scope);
   }

   /** The walk of a query that a text of SQL embeds. */
   protected embedded(): MemberWalk {
      return new MemberWalk(this.modelDef, this.stored, true, this.redeclared);
   }

   protected override output(field: Obj, scope: Scope): void {
      if (this.takesOutput && field.type !== "turtle") {
         if (field.e) return this.condition(field.e, scope);
         const path = field.path as string[];
         if (this.find(path, scope).def.type !== "turtle") {
            return this.field(path, scope);
         }
      }
      super.output(field, scope);
   }

   protected override named(name: string, scope: Scope): Found {
      const found = super.named(name, scope);
      if (scope.struct && this.redeclared?.has(name, scope.struct)) {
         this.isRedeclared = true;
      }
      return found;
   }

   /** Across a join, an aggregate counts the rows of a source by its primary key. */
   private keyOf({ struct }: Scope): void {
      const key = struct?.primaryKey;
      if (struct && key && this.redeclared?.has(String(key), struct)) {
         this.isRedeclared = true;
      }
   }

   /** Takes each field that `e` reads, compared or computed. */
   override condition(e: unknown, scope: Scope): void {
      for (const node of nodesIn(e)) {
         if (node.node === "filterCondition") this.condition(node.e, scope);
         else if (node.node === "arrayQuery") throw new NotKnown();
         else if (node.node === "field") {
            this.field(node.path as string[], scope);
         } else if (node.node === "outputField") {
            this.outputOf(String(node.name), scope);
         } else if (node.node === "parameter") {
            const { value, scope: own } = this.argument(node, scope);
            this.condition(value, own);
         }
      }
   }

   /** Takes what a `having:` names: an output of the stage that it stands in. */
   private outputOf(name: string, scope: Scope): void {
      const found = listOf(scope.stage?.queryFields).find(
         (one) => outputName(one) === name,
      );
      if (found?.e) return this.condition(found.e, scope);
      if (found?.type !== "fieldref") throw new NotKnown();
      this.field(found.path as string[], scope);
   }

   field(path: readonly string[], scope: Scope): void {
      const { def, scope: own, isOutput } = this.find([...path], scope);
      if (def.type === "turtle") throw new NotKnown();
      if (isOutput) {
         if (def.e) return this.condition(def.e, own);
         return this.field(def.path as string[], own);
      }
      const name = path[path.length - 1];
      const { struct, joins = [] } = own;
      const member = this.stored.member(joins, name, def, struct);
      if (member === "inexact") this.isInexact = true;
      if (member !== undefined || this.stored.isColumn(name, def, struct))
         return;
      if (this.isVisited(def, own)) return;
      if (def.e && (def.e as Obj).node !== "compositeField") {
         return this.condition(def.e, own);
      }
      if (own.from || def.join !== undefined) throw new NotKnown();
      const type = String(own.struct?.type);
      if (type !== "query_source" && type !== "composite") return;
      for (const from of this.sourcesOf(own)) {
         this.field([String(def.name)], from);
      }
   }

   /** Whether `part` was taken before, from the same source by the same joins. */
   protected override isVisited(part: unknown, scope: Scope): boolean {
      const { struct, joins = [] } = scope;
      const byStruct = this.taken.get(part) ?? new Map<unknown, Set<string>>();
      this.taken.set(part, byStruct);
      const paths = byStruct.get(struct) ?? new Set<string>();
      byStruct.set(struct, paths);
      const path = JSON.stringify(joins);
      if (!paths.has(path)) {
         paths.add(path);
         return false;
      }
      // One with arguments is taken again, as what they say can differ.
      return super.isVisited(part, scope);
   }

   /** The build read an inlined join's `on:` and its source's conditions. */
   protected override join(def: Obj, own: Scope, scope: Scope): void {
      this.keyOf(own);
      this.keyOf(scope);
      if (!this.stored.isInlined(own.joins ?? [], def)) {
         super.join(def, own, scope);
      }
   }
}
