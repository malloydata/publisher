// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the conditions of a compiled query compare, when an access rule stands on it:
 * a gate that reads a field, or any expression that reads a protected given.
 *
 * A condition is known to answer alike from a stored table and live where it compares,
 * by value, columns of real tables that are carried unchanged. Under a rule every
 * condition of the query is held to this, at any depth: gates, `where:`, `having:`,
 * the filter of a measure, and the `on:` of each join that the query uses. If one is
 * not, the query is answered live.
 *
 * It is a list of what is known, and all else is live:
 * - A condition is `and`, `or` and `not` of `= != < <= > >= in` and `is null`, or a
 *   boolean column. Each side is such a column, or an expression that reads no field.
 * - Carried unchanged: selected, renamed, a key of a grouping, or read through a join,
 *   at any number of stages. Any other expression is computed.
 *
 * Whether a column is a real table's is for the caller (`domain/real_tables.ts`).
 */

import type { ModelDef, SourceDef } from "@malloydata/malloy";
import { fieldNameOf, fieldsByName, isRealJoin } from "../../model/ir/fields";
import {
   declaredGivensReached,
   type PreparedQueryView,
   resolveStructRef,
} from "../../model/ir/prepared_query";
import type { ComparedColumn } from "../domain/real_tables";

export type Obj = Record<string, unknown>;

/** `none`: no rule. `computed`: a condition that a stored table cannot answer. */
type AccessTerms = "none" | "computed" | ComparedColumn[];

/** Where a name is looked up: a source, or what a stage of a query is given. */
export interface Scope {
   struct?: Obj;
   /** The joins it was reached through, from the source that the query reads. */
   joins?: readonly string[];
   /** The stage of a query that it is the input of. */
   stage?: Obj;
   /** The stage whose output it is. */
   from?: { stage: Obj; input: Scope };
   /** What a stage adds to it. */
   added?: ReadonlyMap<string, Obj>;
   /** The arguments that a source is read with. */
   args?: Obj;
   /** Where those are written, and whose parameters its query may read. */
   outer?: Scope;
}

/** A field as {@link AccessTermWalk.find} finds it, with where its expression is read. */
export interface Found {
   def: Obj;
   scope: Scope;
   /** A column of a stage's output, which stands in `scope` as that stage has it. */
   isOutput?: true;
}

/** What the walk does not know. */
export class NotKnown extends Error {}

/** A walk that takes more is not worth its answer. */
const MOST_STEPS = 100_000;

const COMPARES = new Set(["=", "!=", "<", "<=", ">", ">="]);
const JOINS_TERMS = new Set(["and", "or", "not", "()"]);
const IS_NULL = new Set(["is-null", "is-not-null"]);
/** Of these alone an expression reads no field, and holds no text of SQL. */
const READS_NO_FIELD = new Set([
   ...COMPARES,
   ...JOINS_TERMS,
   ...IS_NULL,
   ...["given", "parameter", "now", "null", "true", "false"],
   ...["numberLiteral", "stringLiteral", "arrayLiteral", "filterLiteral"],
   ...["dateLiteral", "timestampLiteral", "timestamptzLiteral"],
   ...["+", "-", "*", "/", "%", "unary-", "coalesce", "case", "cast"],
   ...["in", "inGiven", "like", "!like", "filterMatch", "function_call"],
   ...["delta", "trunc", "extract", "timeDiff"],
]);
const STAGES = new Set(["reduce", "project"]);
/** What holds no part of an expression. */
const NOT_READ = new Set([
   "at",
   "location",
   "overload",
   "typeDef",
   "refSummary",
   "fieldUsage",
   "givenUsage",
]);

/**
 * The columns that the conditions of `view` compare. `gates`: the compiled conditions
 * of the gates on its entry point, whose fields are that source's. `isProtected` goes
 * by a given's declared name.
 */
export function accessTermsOf(
   view: Pick<PreparedQueryView, "query" | "modelDef">,
   gates: readonly unknown[],
   isProtected: (given: string) => boolean,
): AccessTerms {
   const { query, modelDef } = view;
   const reached = declaredGivensReached(view).some(isProtected);
   if (!reached && gates.length === 0) return "none";
   try {
      if (!query || !modelDef) return "computed";
      const walk = new AccessTermWalk(modelDef, isProtected);
      const entry = walk.sourceOf(query);
      const rules = gates.map((gate) => (gate as Obj).e ?? gate);
      if (!reached && rules.every((e) => walk.readsNoField(e, entry))) {
         return "none";
      }
      walk.query(query);
      for (const e of rules) walk.condition(e, entry);
      return [...walk.columns.values()];
   } catch (error) {
      if (error instanceof NotKnown || error instanceof RangeError) {
         return "computed";
      }
      throw error;
   }
}

/** Whether `e` compares something by `=` or `in`, so it could be meant as an access rule. */
function comparesByValue(e: unknown): boolean {
   return nodesIn(e).some(({ node }) =>
      ["=", "in", "inGiven"].includes(String(node)),
   );
}

/**
 * Of each term of `condition`, a condition of `source`, that compares a given by `=` or
 * `in` with something that is computed: the given's declared name, and a field that it
 * is computed from, where it reads one. What another term or a join compares does not
 * count, and nor does where a column that is carried unchanged comes from.
 */
export function computedBesideGivens(
   condition: unknown,
   source: SourceDef,
   modelDef: ModelDef,
): { given: string; from?: string }[] {
   const walk = new AccessTermWalk(modelDef, () => false, true);
   return termsOf(condition).flatMap((term) => {
      const [given] = declaredGivensReached({
         query: { condition: term },
         modelDef,
      });
      if (given === undefined || !comparesByValue(term)) return [];
      const found = walk.computedIn(term, { struct: source as unknown as Obj });
      return found ? { given, ...found } : [];
   });
}

/** Of each output column of `view` that it carries unchanged, the columns of tables that it is. */
export function columnsCarried({
   query,
   modelDef,
}: Pick<PreparedQueryView, "query" | "modelDef">): Record<
   string,
   ComparedColumn[]
> {
   if (!query || !modelDef) return {};
   return new AccessTermWalk(modelDef, () => false).outputs(query);
}

export class AccessTermWalk {
   private steps = 0;
   columns = new Map<string, ComparedColumn>();
   /** What was taken, by the source that its names are looked up in. */
   private readonly visited = new Map<unknown, Set<unknown>>();
   private readonly joining = new Map<unknown, Set<unknown>>();

   constructor(
      protected readonly modelDef: ModelDef,
      private readonly isProtected: (given: string) => boolean,
      /** Whether it only follows fields, past what the joins on the way compare. */
      private readonly isPastJoins = false,
   ) {}

   // ---- What stands in a query ------------------------------------------

   sourceOf(query: Obj, outer?: Scope): Scope {
      const struct = resolveStructRef(
         query.compositeResolvedSourceDef ?? query.structRef,
         this.modelDef,
      ) as Obj | undefined;
      if (!struct) throw new NotKnown();
      const args = query.sourceArguments ?? struct.arguments;
      return { struct, args: args as Obj | undefined, outer };
   }

   query(query: Obj, outer?: Scope): void {
      const scope = this.sourceOf(query, outer);
      this.source(scope);
      this.conditions(query, scope);
      this.pipeline(query.pipeline, scope);
   }

   /** Whether `part` was visited, read with no argument that could change what it says. */
   protected isVisited(part: unknown, scope: Scope): boolean {
      for (
         let at: Scope | undefined = scope;
         at;
         at = at.from?.input ?? at.outer
      )
         if (at.args && Object.keys(at.args).length > 0) return false;
      return isAdded(this.visited, part, scope.struct);
   }

   source(scope: Scope): void {
      const struct = scope.struct!;
      if (this.isVisited(struct, scope)) return;
      this.conditions(struct, scope);
      if (struct.type === "query_source") {
         this.query(struct.query as Obj, scope);
      }
      if (struct.type === "composite") {
         for (const member of struct.sources as Obj[]) {
            this.source({ struct: member, outer: scope });
         }
      }
      // Queries that a text of SQL embeds.
      const query = { embedded: struct.selectSegments };
      const embedded = declaredGivensReached({
         query,
         modelDef: this.modelDef,
      });
      if (embedded.some(this.isProtected)) throw new NotKnown();
   }

   private conditions(holder: Obj, scope: Scope): void {
      for (const { e } of listOf(holder.filterList)) this.condition(e, scope);
   }

   private pipeline(pipeline: unknown, first: Scope): void {
      let input = first;
      for (const stage of listOf(pipeline)) {
         const scope = this.inputOf(stage, input);
         if (!STAGES.has(String(stage.type))) throw new NotKnown();
         this.conditions(stage, scope);
         for (const field of listOf(stage.queryFields)) {
            this.output(field, scope);
         }
         // The joins that its SQL has.
         for (const path of [
            ...listOf(stage.activeJoins).map(({ path }) => path as string[]),
            ...((stage.alwaysJoins as string[] | undefined) ?? []).map(
               (name) => [name],
            ),
         ]) {
            this.find(path, scope);
         }
         input = { from: { stage, input: scope } };
      }
   }

   private inputOf(stage: Obj, input: Scope): Scope {
      if (!Array.isArray(stage.extendSource)) return { ...input, stage };
      return {
         ...input,
         stage,
         added: fieldsByName({ fields: stage.extendSource }) as Map<
            string,
            Obj
         >,
      };
   }

   protected output(field: Obj, scope: Scope): void {
      if (field.type === "turtle") return this.pipeline(field.pipeline, scope);
      if (field.e) return this.expression(field.e, scope);
      if (field.type !== "fieldref") throw new NotKnown();
      const found = this.find(field.path as string[], scope);
      if (found.def.type === "turtle") {
         this.pipeline(found.def.pipeline, found.scope);
      } else if (found.def.e && !found.isOutput) {
         this.expression(found.def.e, found.scope);
      }
   }

   // ---- Expressions -------------------------------------------------------

   /** Takes what an output is made of: a condition in it, or all of it where it reads a protected given. */
   private expression(e: unknown, scope: Scope): void {
      let isRule = false;
      for (const node of nodesIn(e)) {
         if (node.node === "filterCondition") this.condition(node.e, scope);
         else if (node.node === "arrayQuery") throw new NotKnown();
         else if (node.node === "parameter") isRule = true;
         else if (node.node === "given") isRule ||= this.isRule(node);
         else if (node.node === "field") {
            const found = this.find(node.path as string[], scope);
            const { def, scope: own, isOutput } = found;
            if (def.e && !isOutput && !this.isVisited(def, own)) {
               this.expression(def.e, own);
            }
         }
      }
      if (isRule) this.condition(e, scope);
   }

   private isRule({ id, refName }: Obj): boolean {
      const { name = refName } = this.modelDef.givens?.[id as string] ?? {};
      return this.isProtected(String(name));
   }

   /** Takes the columns that `e` compares. Throws where a stored table cannot answer it. */
   condition(e: unknown, scope: Scope): void {
      if (this.readsNoField(e, scope)) return;
      const node = e as Obj;
      const kids = (node.kids ?? {}) as Obj;
      const kind = String(node.node);
      if (JOINS_TERMS.has(kind)) {
         for (const kid of kidsOf(node)) this.condition(kid, scope);
      } else if (COMPARES.has(kind)) {
         this.compared(kids.left, scope);
         this.compared(kids.right, scope);
      } else if (kind === "in") {
         this.compared(kids.e, scope);
         for (const one of listOf(kids.oneOf)) this.compared(one, scope);
      } else if (kind === "inGiven" || IS_NULL.has(kind)) {
         this.compared(node.e, scope);
      } else if (kind === "field") {
         const found = this.find(node.path as string[], scope);
         const inner = found.isOutput ? undefined : found.def.e;
         if (inner) this.condition(inner, found.scope);
         else this.compared(node, scope);
      } else throw new NotKnown();
   }

   readsNoField(e: unknown, scope: Scope): boolean {
      const nodes = nodesIn(e);
      return (
         nodes.length > 0 &&
         nodes.every((node) => {
            if (node.node === "parameter") {
               const { value, scope: own } = this.argument(node, scope);
               return this.readsNoField(value, own);
            }
            return (
               READS_NO_FIELD.has(String(node.node)) &&
               // A type written in SQL, and an aggregate or a window.
               !("dstSQLType" in node) &&
               (node.expressionType ?? "scalar") === "scalar"
            );
         })
      );
   }

   // ---- Fields ------------------------------------------------------------

   /**
    * What each output of `query` is, where it is carried unchanged, with what the
    * conditions of the query compare. None is, where one of those is not known.
    */
   outputs(query: Obj): Record<string, ComparedColumn[]> {
      const isKnown = (take: () => void): boolean => {
         try {
            take();
            return true;
         } catch (error) {
            if (error instanceof NotKnown || error instanceof RangeError) {
               return false;
            }
            throw error;
         }
      };
      if (!isKnown(() => this.query(query))) return {};
      const compared = this.columns;
      const from = { struct: { type: "query_source", query } };
      const names = listOf(listOf(query.pipeline).at(-1)?.queryFields);
      return Object.fromEntries(
         names.flatMap((field) => {
            const name = outputName(field);
            if (name === undefined) return [];
            this.columns = new Map(compared);
            const carry = () =>
               this.sourcesOf(from).forEach((s) => this.carried([name], s));
            return isKnown(carry) ? [[name, [...this.columns.values()]]] : [];
         }),
      );
   }

   private compared(e: unknown, scope: Scope): void {
      if (this.readsNoField(e, scope)) return;
      const { node, e: inner, path } = e as Obj;
      if (node === "()") return this.compared(inner, scope);
      if (node !== "field") throw new NotKnown();
      this.carried(path as string[], scope);
   }

   /** Follows a field to the columns of tables that it is, unchanged. */
   private carried(path: string[], scope: Scope): void {
      const { def, scope: own } = this.find(path, scope);
      if (def.type === "turtle") throw new NotKnown();
      if (def.e) return this.compared(def.e, own);
      if (def.type === "fieldref") {
         return this.carried(def.path as string[], own);
      }
      if (own.from || def.join !== undefined) throw new NotKnown();
      const column = String(def.name);
      if (own.struct?.type === "table") {
         const { connection, tablePath } = own.struct;
         const table = String(tablePath);
         const connectionName = String(connection);
         const key = JSON.stringify([connectionName, table, column]);
         this.columns.set(key, { connectionName, table, column });
         return;
      }
      for (const from of this.sourcesOf(own)) this.carried([column], from);
   }

   /** Whether a side of `term` is computed, with a field that it is computed from. */
   computedIn(term: Obj, scope: Scope): { from?: string } | undefined {
      const kids = (term.kids ?? {}) as Obj;
      const kind = String(term.node);
      const sides = COMPARES.has(kind)
         ? [kids.left, kids.right]
         : kind === "in"
           ? [kids.e, ...listOf(kids.oneOf)]
           : [kind === "inGiven" ? term.e : term];
      try {
         for (const side of sides) {
            const found = this.computed(side, scope);
            if (found) return found;
         }
      } catch (error) {
         // Not known to be computed.
         if (!(error instanceof NotKnown || error instanceof RangeError)) {
            throw error;
         }
      }
      return undefined;
   }

   private computed(e: unknown, scope: Scope): { from?: string } | undefined {
      if (this.readsNoField(e, scope)) return undefined;
      const { node, e: inner, path } = e as Obj;
      if (node === "()") return this.computed(inner, scope);
      if (node === "field") return this.computedField(path as string[], scope);
      const read = nodesIn(e).find((one) => one.node === "field");
      return read ? { from: (read.path as string[]).join(".") } : {};
   }

   private computedField(
      path: string[],
      scope: Scope,
   ): { from?: string } | undefined {
      const { def, scope: own } = this.find(path, scope);
      const isOfMembers = (def.e as Obj | undefined)?.node === "compositeField";
      if (def.e && !isOfMembers) return this.computed(def.e, own);
      if (def.type === "fieldref") {
         return this.computedField(def.path as string[], own);
      }
      // A column of a table, of a text of SQL, or a part of a record.
      const type = String(own.struct?.type);
      if (def.type === "turtle" || own.from || def.join !== undefined) {
         return undefined;
      }
      if (type !== "query_source" && type !== "composite") return undefined;
      for (const from of this.sourcesOf(own)) {
         const found = this.computedField([String(def.name)], from);
         if (found) return found;
      }
      return undefined;
   }

   /** What the columns of a source are taken from: its query's last stage, or its members. */
   protected sourcesOf(scope: Scope): Scope[] {
      const { struct } = scope;
      if (struct?.type === "composite") {
         const members = struct.sources as Obj[];
         if (members.length === 0) throw new NotKnown();
         return members.map((one) => ({ struct: one, outer: scope }));
      }
      if (struct?.type !== "query_source") throw new NotKnown();
      const query = struct.query as Obj;
      let last = this.sourceOf(query, scope);
      for (const stage of listOf(query.pipeline)) {
         last = { from: { stage, input: this.inputOf(stage, last) } };
      }
      return [last];
   }

   /** The field that `path` names, and visits each join on the way. */
   protected find(path: string[], scope: Scope): Found {
      if (++this.steps > MOST_STEPS) throw new NotKnown();
      let at = scope;
      for (const [i, name] of path.entries()) {
         const found = this.named(name, at);
         const { def } = found;
         if (!isRealJoin(def)) {
            return i === path.length - 1 ? found : this.partOf(found);
         }
         at = {
            struct: def,
            args: def.arguments as Obj | undefined,
            outer: found.scope,
            joins: [...(found.scope.joins ?? []), name],
         };
         this.join(def, at, found.scope);
         if (i === path.length - 1) return { def, scope: at };
      }
      throw new NotKnown();
   }

   /** A part of a record, an array or a nested query: no column of a table. */
   private partOf({ def, scope }: Found): Found {
      if (def.type === "fieldref") {
         return this.partOf(this.find(def.path as string[], scope));
      }
      // The stages of a nested query are taken where it is an output.
      return { def: { type: "turtle", e: def.e }, scope };
   }

   protected join(def: Obj, own: Scope, scope: Scope): void {
      if (this.isPastJoins) return;
      if (isAdded(this.joining, def, scope.struct)) return;
      if (this.isVisited(def, scope)) return;
      this.source(own);
      if (def.onExpression) this.condition(def.onExpression, scope);
      this.joining.get(def)?.delete(scope.struct);
   }

   protected named(name: string, scope: Scope): Found {
      const added = scope.added?.get(name);
      if (added) return { def: added, scope };
      if (scope.struct) {
         const def = fieldsByName<Obj>(scope.struct).get(name);
         if (def) return { def, scope };
      }
      if (scope.from) {
         const { stage, input } = scope.from;
         const def = STAGES.has(String(stage.type))
            ? listOf(stage.queryFields).find((one) => outputName(one) === name)
            : undefined;
         if (def) return { def, scope: input, isOutput: true };
      }
      throw new NotKnown();
   }

   protected argument(
      node: Obj,
      scope: Scope,
   ): { value: unknown; scope: Scope } {
      const name = String((node.path as string[])[0]);
      for (
         let at: Scope | undefined = scope;
         at;
         at = at.from?.input ?? at.outer
      ) {
         const given = at.args?.[name] as Obj | undefined;
         if (given?.value) return { value: given.value, scope: at.outer ?? {} };
         const declared = at.struct?.parameters as Obj | undefined;
         const { value } = (declared?.[name] ?? {}) as Obj;
         if (value) return { value, scope: {} };
      }
      throw new NotKnown();
   }
}

/** Whether `seen` has `part` for `by`, which it has from now on. */
function isAdded(
   seen: Map<unknown, Set<unknown>>,
   part: unknown,
   by: unknown,
): boolean {
   const of = seen.get(part) ?? new Set();
   if (of.has(by)) return true;
   seen.set(part, of.add(by));
   return false;
}

export const listOf = (list: unknown): Obj[] =>
   Array.isArray(list) ? (list as Obj[]) : [];

/** The name of a column of a stage's output: a reference has that of what it names. */
export const outputName = (field: Obj): string | undefined =>
   field.type === "fieldref"
      ? (field.path as string[]).at(-1)
      : fieldNameOf(field);

/** The nodes of an expression, itself among them, but none in a filter condition, nor a field's definition. */
export function nodesIn(e: unknown): Obj[] {
   const out: Obj[] = [];
   const next: unknown[] = [e];
   while (next.length > 0) {
      const node = next.pop();
      if (node === null || typeof node !== "object") continue;
      if (!Array.isArray(node) && "node" in node) out.push(node as Obj);
      if ((node as Obj).node === "filterCondition") continue;
      for (const [key, value] of Object.entries(node)) {
         if (!NOT_READ.has(key)) next.push(value);
      }
   }
   return out;
}

/** What `and`, `or` and `not` join in a condition. */
function termsOf(e: unknown): Obj[] {
   const node = e as Obj;
   return JOINS_TERMS.has(String(node.node))
      ? kidsOf(node).flatMap(termsOf)
      : [node];
}

/** The expressions that `node` is made of. */
function kidsOf(node: Obj): unknown[] {
   const kids = Object.values((node.kids as Obj | undefined) ?? {}).flat();
   return "e" in node ? [node.e, ...kids] : kids;
}

/** A source read by a query that uses each join it declares, and nothing else of it. */
export function sourceAlone(
   source: SourceDef,
   modelDef: ModelDef,
): Pick<PreparedQueryView, "query" | "modelDef"> {
   const activeJoins = joinPaths(source).map((path) => ({ path }));
   const stage = { type: "project", queryFields: [], activeJoins };
   return {
      query: { structRef: source, pipeline: [stage], givenUsage: [] },
      modelDef,
   };
}

const joinPaths = (source: object, to: string[] = []): string[][] =>
   [...fieldsByName<Obj>(source)].flatMap(([name, def]) =>
      isRealJoin(def) ? [[...to, name], ...joinPaths(def, [...to, name])] : [],
   );

/** The conditions of the source a query reads, as compiled. */
export function sourceConditions({
   structRef,
}: Pick<PreparedQueryView, "structRef">): unknown[] {
   return (structRef as SourceDef).filterList ?? [];
}
