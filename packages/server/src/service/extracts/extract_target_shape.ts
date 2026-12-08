// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an extract's copy holds that its readers' queries can tell apart
 * from live (docs/extracts.md, "Targets, and running them" and "The
 * EXTRACT_* errors"), read from the extract query's compiled IR, never from
 * its text:
 *
 * - **whereable outputs**: the outputs a refinement's `where:` may name,
 *   each a plain projection of a same-named, non-aggregate field of the
 *   final stage's input. Live, a refinement's `where:` resolves against
 *   that input; on the copy, against the outputs, so only these two agree.
 *   A measure output, an output only the target defines (`x is …`, or a
 *   field of its own `extend:`) and one that shadows an input field with
 *   another value are not whereable.
 * - **zone-dependent outputs**: each output whose stored value depends on
 *   the build's time zone: a truncation or extraction of a timestamp, a
 *   cast of one to another type, or a function over one, through any field
 *   it reads, at any depth. The copy holds it computed in the build's zone,
 *   which a `timezone:` query cannot change at read.
 * - **output-filtering constructs**: `limit`, `all()`/`exclude()`,
 *   `calculate` (a window function) and `nest`, which a refinement's `where:` on the copy runs
 *   after where live it runs before (`extract-refinement-filters-output`).
 *
 * Every read fails closed: an output whose origin cannot be read is not
 * whereable and is zone-dependent.
 *
 * Pure.
 */

import { queryStageZone } from "../governance/ir/compiled_model";
import {
   expressionIsAggregate,
   expressionIsAnalytic,
   type ModelDef,
} from "@malloydata/malloy";

/** A compiled field, struct or segment, read loosely: the IR is Malloy's. */
type Node = Record<string, unknown>;

/** What an extract's copy holds, as its readers' queries can tell it apart from live. */
export interface ExtractQueryShape {
   /** The outputs a refinement's `where:` may name. */
   whereable: ReadonlySet<string>;
   /** The outputs whose stored value depends on the build's time zone. */
   zoneDependent: ReadonlySet<string>;
   /** The output-filtering constructs it uses, as the warning names them, in first-use order. */
   filtersOutput: readonly string[];
   /** Every output, in order. */
   outputs: readonly string[];
   /** Its head as a message names it: a named source, or `<connection>.table('<path>')`. */
   head: string;
   /**
    * The one zone its query computes every truncation in (unset is UTC),
    * as stored tables read it (governance/ir, `queryStageZone`); undefined
    * when it could not be told, so no zone is its.
    */
   buildZone?: { zone: string | undefined };
}

const isNode = (v: unknown): v is Node =>
   typeof v === "object" && v !== null && !Array.isArray(v);

/** A field's output name: `as`, else `name`. */
const nameOf = (f: Node): string | undefined =>
   (typeof f.as === "string" ? f.as : undefined) ??
   (typeof f.name === "string" ? f.name : undefined);

/** `ref` (a struct, or a model name of one) as a struct. */
export function structOf(
   ref: unknown,
   modelDef: Pick<ModelDef, "contents">,
): Node | undefined {
   if (typeof ref === "string") {
      const def = (modelDef.contents as Record<string, unknown>)[ref];
      return isNode(def) ? def : undefined;
   }
   return isNode(ref) ? ref : undefined;
}

/** The fields of `struct`. */
export function fieldsOf(struct: Node | undefined): Node[] {
   return Array.isArray(struct?.fields)
      ? (struct.fields as unknown[]).filter(isNode)
      : [];
}

/** The field of `struct` named `name`. */
export function fieldOf(
   struct: Node | undefined,
   name: string,
): Node | undefined {
   return fieldsOf(struct).find((f) => nameOf(f) === name);
}

/** A segment's fields, as its stage outputs them. */
export function queryFieldsOf(segment: Node | undefined): Node[] {
   return Array.isArray(segment?.queryFields)
      ? (segment.queryFields as unknown[]).filter(isNode)
      : [];
}

/** A segment's `extend:` fields. */
function extendFieldsOf(segment: Node | undefined): Node[] {
   return Array.isArray(segment?.extendSource)
      ? (segment.extendSource as unknown[]).filter(isNode)
      : [];
}

/** The pipeline of `query`. */
export function pipelineOf(query: Node | undefined): Node[] {
   return Array.isArray(query?.pipeline)
      ? (query.pipeline as unknown[]).filter(isNode)
      : [];
}

/** The output name a query field gives: its own name, or a reference's last part. */
export function outputNameOf(qf: Node): string | undefined {
   if (qf.type === "fieldref" && Array.isArray(qf.path)) {
      const last = qf.path[qf.path.length - 1];
      return typeof last === "string" ? last : undefined;
   }
   return nameOf(qf);
}

/** Every `field` node's path in `e`, at any depth. */
export function fieldPathsIn(e: unknown): string[][] {
   const out: string[][] = [];
   const walk = (v: unknown) => {
      if (Array.isArray(v)) {
         for (const x of v) walk(x);
         return;
      }
      if (!isNode(v)) return;
      if (
         v.node === "field" &&
         Array.isArray(v.path) &&
         v.path.every((p) => typeof p === "string")
      ) {
         out.push(v.path as string[]);
      }
      for (const [k, x] of Object.entries(v)) {
         // A function's dialect templates are not the query's fields.
         if (k === "overload" || k === "typeDef" || k === "at") continue;
         walk(x);
      }
   };
   walk(e);
   return out;
}

/** Every node in `e` (not descending into a function's overload). */
function nodesIn(e: unknown): Node[] {
   const out: Node[] = [];
   const walk = (v: unknown) => {
      if (Array.isArray(v)) {
         for (const x of v) walk(x);
         return;
      }
      if (!isNode(v)) return;
      if (typeof v.node === "string") out.push(v);
      for (const [k, x] of Object.entries(v)) {
         if (k === "overload" || k === "typeDef" || k === "at") continue;
         walk(x);
      }
   };
   walk(e);
   return out;
}

const TIMESTAMPS = new Set(["timestamp", "timestamptz"]);

/** A type, read loosely: `{ type }`. */
function typeName(t: unknown): string | undefined {
   return isNode(t) && typeof t.type === "string" ? t.type : undefined;
}

/**
 * Whether `e` itself computes a zone-dependent value from a timestamp: a
 * truncation or extraction of one (a date's is zone-free), a cast of one to
 * another type, or a function call with one among its arguments. Fails
 * closed: an operand whose type is not recorded counts as a timestamp.
 */
function zoneDependentNode(n: Node): boolean {
   if (n.node === "trunc" || n.node === "extract") {
      const operand = isNode(n.e) ? typeName(n.e.typeDef) : undefined;
      return operand === undefined || TIMESTAMPS.has(operand);
   }
   if (n.node === "cast") {
      const src = typeName(n.srcType);
      const dst = typeName(n.dstType);
      if (src === undefined) return dst !== undefined && !TIMESTAMPS.has(dst);
      return TIMESTAMPS.has(src) && !(dst !== undefined && TIMESTAMPS.has(dst));
   }
   if (n.node === "function_call") {
      const args = Array.isArray(n.kids)
         ? n.kids
         : isNode(n.kids) && Array.isArray(n.kids.args)
           ? n.kids.args
           : [];
      return (args as unknown[]).some(
         (a) => isNode(a) && TIMESTAMPS.has(typeName(a.typeDef) ?? ""),
      );
   }
   return false;
}

/** Where a field reference is read: a struct, or a stage of a query's pipeline. */
type Scope =
   | { kind: "struct"; struct: Node }
   | { kind: "stage"; query: Node; index: number; head: Node | undefined };

/**
 * Reads an extract query's compiled definition: each question asked of an
 * output follows its references down to the columns it reads, through the
 * query's stages, its source's dimensions, joins and query-shaped sources.
 */
class ShapeReader {
   private readonly zoneMemo = new Map<string, boolean>();

   constructor(private readonly modelDef: Pick<ModelDef, "contents">) {}

   headOf(query: Node): Node | undefined {
      return structOf(query.structRef, this.modelDef);
   }

   /** Whether the field `path` names in `scope` holds a zone-dependent value. */
   zoneDependent(scope: Scope, path: readonly string[], depth = 0): boolean {
      if (depth > 64 || path.length === 0) return true;
      if (scope.kind === "stage") {
         if (scope.index < 0) {
            return scope.head
               ? this.zoneDependent(
                    { kind: "struct", struct: scope.head },
                    path,
                    depth + 1,
                 )
               : true;
         }
         const segment = pipelineOf(scope.query)[scope.index];
         const [first] = path;
         const own = extendFieldsOf(segment).find((f) => nameOf(f) === first);
         if (own && path.length === 1) {
            return this.exprZoneDependent(scope, own.e, depth + 1);
         }
         // A later stage reads the stage before's outputs; the first reads
         // the head, a joined path included.
         if (scope.index === 0) {
            return this.zoneDependent({ ...scope, index: -1 }, path, depth + 1);
         }
         return this.outputZoneDependent(
            scope.query,
            scope.index - 1,
            first,
            scope.head,
            depth + 1,
         );
      }
      let struct: Node | undefined = scope.struct;
      for (const part of path.slice(0, -1)) {
         struct = fieldOf(struct, part);
         if (!struct || !Array.isArray(struct.fields)) return true;
      }
      const name = path[path.length - 1];
      const field = fieldOf(struct, name);
      if (!field || !struct) return true;
      const key = `${String(struct.name ?? "")}\u0000${String(
         isNode(struct.location) ? JSON.stringify(struct.location) : "",
      )}\u0000${name}`;
      const memo = this.zoneMemo.get(key);
      if (memo !== undefined) return memo;
      this.zoneMemo.set(key, true); // a cycle fails closed
      let result: boolean;
      if (field.e !== undefined) {
         result = this.exprZoneDependent(
            { kind: "struct", struct },
            field.e,
            depth + 1,
         );
      } else if (struct.type === "query_source" && isNode(struct.query)) {
         const query = struct.query;
         const last = pipelineOf(query).length - 1;
         result = this.outputZoneDependent(
            query,
            last,
            name,
            this.headOf(query),
            depth + 1,
         );
      } else {
         // A column the table holds: a timestamp is stored as its instant,
         // which a read in any zone renders correctly.
         result = false;
      }
      this.zoneMemo.set(key, result);
      return result;
   }

   /** Whether stage `index` of `query` outputs `name` zone-dependently. */
   outputZoneDependent(
      query: Node,
      index: number,
      name: string,
      head: Node | undefined,
      depth: number,
   ): boolean {
      if (depth > 64 || index < 0) return true;
      const segment = pipelineOf(query)[index];
      const qf = queryFieldsOf(segment).find((f) => outputNameOf(f) === name);
      if (!qf) return true;
      const scope: Scope = { kind: "stage", query, index, head };
      if (qf.type === "fieldref" && Array.isArray(qf.path)) {
         return this.zoneDependent(scope, qf.path as string[], depth + 1);
      }
      if (qf.type === "turtle") return false;
      return this.exprZoneDependent(scope, qf.e, depth + 1);
   }

   /** Whether `e`, read in `scope`, computes or reads a zone-dependent value. */
   exprZoneDependent(scope: Scope, e: unknown, depth: number): boolean {
      if (e === undefined) return true;
      if (nodesIn(e).some(zoneDependentNode)) return true;
      // A field read inside a stage resolves against that stage's input:
      // its own `extend:`, else the stage before's outputs or the head.
      return fieldPathsIn(e).some((p) =>
         this.zoneDependent(scope, p, depth + 1),
      );
   }
}

/** The constructs of `segment` that filter its output, by the warning's names. */
function outputFilteringConstructs(
   segment: Node,
   head: Node | undefined,
   index: number,
): string[] {
   const found = new Set<string>();
   if (segment.limit !== undefined && segment.limit !== null) {
      found.add("limit");
   }
   const scanExpr = (e: unknown, expressionType: unknown) => {
      for (const n of nodesIn(e)) {
         if (n.node === "all") found.add("all()");
         if (n.node === "exclude") found.add("exclude()");
      }
      if (
         typeof expressionType === "string" &&
         expressionIsAnalytic(
            expressionType as Parameters<typeof expressionIsAnalytic>[0],
         )
      ) {
         found.add("calculate");
      }
   };
   for (const qf of queryFieldsOf(segment)) {
      if (qf.type === "turtle") {
         found.add("nest");
         continue;
      }
      if (qf.type === "fieldref" && Array.isArray(qf.path)) {
         // A reference to a source's own field: a view nested by name, or a
         // measure built on all()/exclude().
         if (index !== 0) continue;
         let struct = head;
         for (const part of (qf.path as string[]).slice(0, -1)) {
            struct = fieldOf(struct, part);
         }
         const target = fieldOf(
            struct,
            (qf.path as string[])[(qf.path as string[]).length - 1],
         );
         if (target?.type === "turtle") found.add("nest");
         else if (target) scanExpr(target.e, target.expressionType);
         continue;
      }
      scanExpr(qf.e, qf.expressionType);
   }
   return [...found];
}

/** `struct` as a message names a query's head. */
function headLabel(query: Node, head: Node | undefined): string {
   if (typeof query.structRef === "string") return query.structRef;
   if (head?.type === "table" && typeof head.tablePath === "string") {
      const connection =
         typeof head.connection === "string" ? head.connection : "";
      // malloy-text: a message naming the author's own head, never compiled
      return `${connection}.table('${head.tablePath}')`;
   }
   return typeof head?.name === "string" ? head.name : "its source";
}

/**
 * The shape of an extract query, from its compiled definition `query` (a
 * named query's, or `s -> v` for a view) in `modelDef`.
 */
export function extractQueryShape(
   query: Node,
   modelDef: Pick<ModelDef, "contents">,
): ExtractQueryShape {
   const reader = new ShapeReader(modelDef);
   const head = reader.headOf(query);
   const pipeline = pipelineOf(query);
   const last = pipeline.length - 1;
   const segment = pipeline[last];
   const outputs = queryFieldsOf(segment)
      .map(outputNameOf)
      .filter((n): n is string => n !== undefined);

   const whereable = new Set<string>();
   if (segment && (segment.type === "reduce" || segment.type === "project")) {
      const own = new Set(
         extendFieldsOf(segment)
            .map(nameOf)
            .filter((n): n is string => n !== undefined),
      );
      const input =
         last === 0
            ? head
            : isNode(pipeline[last - 1]?.outputStruct)
              ? (pipeline[last - 1].outputStruct as Node)
              : undefined;
      for (const qf of queryFieldsOf(segment)) {
         if (qf.type !== "fieldref" || !Array.isArray(qf.path)) continue;
         if (qf.path.length !== 1 || typeof qf.path[0] !== "string") continue;
         const name = qf.path[0];
         if (own.has(name)) continue;
         const field = fieldOf(input, name);
         if (!field) continue;
         if (field.type === "turtle" || Array.isArray(field.fields)) continue;
         const et = field.expressionType;
         if (
            typeof et === "string" &&
            (expressionIsAggregate(
               et as Parameters<typeof expressionIsAggregate>[0],
            ) ||
               expressionIsAnalytic(
                  et as Parameters<typeof expressionIsAnalytic>[0],
               ))
         ) {
            continue;
         }
         whereable.add(name);
      }
   }

   const zoneDependent = new Set<string>();
   for (const name of outputs) {
      if (segment && reader.outputZoneDependent(query, last, name, head, 0)) {
         zoneDependent.add(name);
      }
   }

   const filtersOutput: string[] = [];
   pipeline.forEach((s, i) => {
      for (const c of outputFilteringConstructs(s, head, i)) {
         if (!filtersOutput.includes(c)) filtersOutput.push(c);
      }
   });

   // Its head as compiled: an unread head tells no zone.
   const buildZone = head
      ? queryStageZone({ query: { pipeline, structRef: head } })
      : undefined;
   return {
      whereable,
      zoneDependent,
      filtersOutput,
      outputs,
      head: headLabel(query, head),
      ...(buildZone ? { buildZone } : {}),
   };
}
